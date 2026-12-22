"""Keep deterministic conversion results so that an unchanged mapping is not converted again.

A result is used again only if its key matches. The key covers every input of the conversion,
the code of this tool and the versions of the libraries it uses. Any doubt means "not stored":
the mapping is then converted again. The hash in an entry detects damage, not forgery.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import stat
import sys
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from .io_safety import atomic_write_text

FORMAT_VERSION = 1
MAX_ENTRY_BYTES = 64 * 1024 * 1024
_LIBRARIES = ("sqlglot", "Jinja2", "PyYAML", "pydantic")


def input_key(parts: Sequence[Any]) -> str:
    """Return the SHA-256 of ``parts`` as canonical JSON."""
    text = json.dumps(parts, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def tool_fingerprint(folders: Iterable[Path]) -> str:
    """Hash the files in ``folders``, Python and the libraries; ``""`` if any cannot be read."""
    try:
        parts: list[Any] = [FORMAT_VERSION, sys.version]
        parts += [[name, importlib.metadata.version(name)] for name in _LIBRARIES]
        for folder in folders:
            files = [
                path
                for path in sorted(folder.rglob("*"))
                if path.is_file() and "__pycache__" not in path.parts
            ]
            if not files:
                return ""
            parts.append(
                [
                    [
                        path.relative_to(folder).as_posix(),
                        hashlib.sha256(path.read_bytes()).hexdigest(),
                    ]
                    for path in files
                ]
            )
        return input_key(parts)
    except (OSError, importlib.metadata.PackageNotFoundError):
        return ""


class ResultStore:
    """One JSON file per slot; a new result for a slot replaces the old one."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder

    def path(self, slot: str) -> Path:
        return self.folder / f"{hashlib.sha256(slot.encode('utf-8')).hexdigest()}.json"

    def load(self, slot: str, key: str) -> Any | None:
        """Return the stored payload, or ``None`` if it is missing, damaged or for other inputs."""
        path = self.path(slot)
        try:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_ENTRY_BYTES:
                return None
            entry = json.loads(path.read_text(encoding="utf-8"))
            if entry["slot"] != slot or entry["key"] != key:
                return None
            payload = entry["payload"]
            return payload if input_key([payload]) == entry["sha256"] else None
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            return None

    def save(self, slot: str, key: str, payload: Any) -> bool:
        """Store ``payload``; return ``False`` if it cannot be written."""
        entry = {"slot": slot, "key": key, "sha256": input_key([payload]), "payload": payload}
        try:
            atomic_write_text(self.path(slot), json.dumps(entry))
            return True
        except OSError:
            return False
