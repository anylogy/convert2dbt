"""Deterministic collision-safe naming and name collision registry."""

from __future__ import annotations

import hashlib
import re
import unicodedata

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_TRANSLITERATION = str.maketrans(
    {
        "İ": "I", "ı": "i", "Ş": "S", "ş": "s", "Ğ": "G", "ğ": "g",
        "Ü": "U", "ü": "u", "Ö": "O", "ö": "o", "Ç": "C", "ç": "c",
        "ß": "ss", "Æ": "AE", "æ": "ae", "Ø": "O", "ø": "o", "Ł": "L", "ł": "l",
    }
)  # fmt: skip


class NameCollisionError(ValueError):
    """Raised when two distinct identities normalize to the same output name or stem."""


def ascii_fold(text: str) -> str:
    """Fold Unicode characters (including Turkish and European Latin letters) into ASCII."""
    folded = unicodedata.normalize("NFKD", text.translate(_TRANSLITERATION))
    return folded.encode("ascii", "ignore").decode("ascii")


def slugify_part(text: str) -> str:
    """Normalize one identifier segment into lowercase ASCII ``[a-z0-9_]``."""
    return _SLUG_RE.sub("_", ascii_fold(text).strip().lower()).strip("_")


def stable_stem(*parts: str, hash_len: int = 8) -> str:
    """Build a deterministic, ASCII, collision-resistant stem from one or more raw parts.

    Readable non-empty slugified parts are joined with ``__`` (falling back to ``"unnamed"``
    when all parts fold to empty). When ``hash_len > 0``, a SHA-256 hex suffix over the
    NUL-delimited raw parts is appended so distinct raw names that normalize to the same slug
    (for example ``("F", "Load-1")`` vs ``("F", "Load 1")``, or ``("A_B", "C")`` vs
    ``("A", "B_C")``) never collide.
    """
    if not parts:
        raise ValueError("stable_stem requires at least one part.")
    if hash_len < 0 or hash_len > 64:
        raise ValueError("hash_len must be between 0 and 64.")

    raw_parts = [str(p) for p in parts]
    slug_parts = [slug for p in raw_parts if (slug := slugify_part(p))]
    readable = "__".join(slug_parts) if slug_parts else "unnamed"
    if hash_len == 0:
        return readable
    digest = hashlib.sha256("\x00".join(raw_parts).encode("utf-8")).hexdigest()[:hash_len]
    return f"{readable}__{digest}"


class NameRegistry:
    """Track assigned names or stems within a scope and fail closed on collisions."""

    def __init__(self, *, case_insensitive: bool = True) -> None:
        self._case_insensitive = case_insensitive
        self._owners: dict[str, tuple[str, str]] = {}

    def _key(self, name: str) -> str:
        cleaned = name.strip()
        return cleaned.lower() if self._case_insensitive else cleaned

    def register(self, name: str, owner: str) -> str:
        """Assign ``name`` to ``owner``; idempotent for the same owner, error for another."""
        cleaned_name = name.strip()
        cleaned_owner = owner.strip()
        if not cleaned_name:
            raise ValueError("Registered name must be non-empty.")
        if not cleaned_owner:
            raise ValueError("Owner identifier must be non-empty.")
        key = self._key(cleaned_name)
        existing = self._owners.get(key)
        if existing is not None:
            existing_owner, existing_name = existing
            if existing_owner != cleaned_owner:
                raise NameCollisionError(
                    f"Name collision for '{cleaned_name}': already assigned to "
                    f"'{existing_owner}' (as '{existing_name}'), cannot assign to "
                    f"'{cleaned_owner}'."
                )
            return existing_name
        self._owners[key] = (cleaned_owner, cleaned_name)
        return cleaned_name

    def owner_of(self, name: str) -> str | None:
        """Return the owner assigned to ``name``, or ``None`` if unregistered."""
        existing = self._owners.get(self._key(name))
        return existing[0] if existing is not None else None

    def items(self) -> dict[str, str]:
        """Return a snapshot mapping canonical registered name to owner."""
        return {canon_name: owner for owner, canon_name in self._owners.values()}

    def __contains__(self, name: str) -> bool:
        return self._key(name) in self._owners

    def __len__(self) -> int:
        return len(self._owners)
