"""Validate gate: generated files must still match their provenance content hash (#75).

``convert`` stamps every generated file with an ``inf2dbt-hash`` marker over its content.
A file whose marker no longer matches was edited after generation, so the code that
``validate`` would check is not the code that ``convert`` produced from the signed approval.
Such a file fails validation (``INF-VAL-007``) until it is regenerated, or until a person
removes the marker line to take ownership of it.
"""

from __future__ import annotations

import os
from pathlib import Path

from inf2dbt.convert.dbt_emitter import has_stale_provenance_hash
from inf2dbt.models.diagnostics import ConversionDiagnostic

_SCAN_SUFFIXES: frozenset[str] = frozenset({".sql", ".yml", ".yaml", ".py"})
_SKIP_DIRS: frozenset[str] = frozenset(
    {"target", "dbt_packages", "vendor", "logs", ".git", ".inf2dbt", ".dbt", "__pycache__", ".venv"}
)


def check_provenance_hashes(root: Path) -> tuple[int, list[ConversionDiagnostic]]:
    """Return (files checked, INF-VAL-007 diagnostics) for generated files under ``root``."""
    base = Path(root).expanduser().resolve()
    if not base.is_dir():
        return 0, []
    checked = 0
    diags: list[ConversionDiagnostic] = []
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        dirnames[:] = sorted(d for d in dirnames if d not in _SKIP_DIRS)
        for filename in sorted(filenames):
            path = Path(dirpath) / filename
            if path.suffix.lower() not in _SCAN_SUFFIXES or path.is_symlink():
                continue
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            checked += 1
            if has_stale_provenance_hash(text):
                rel = path.relative_to(base).as_posix()
                diags.append(
                    ConversionDiagnostic.from_code(
                        "INF-VAL-007",
                        source_artifact=rel,
                        target_path=Path(rel),
                        message=(
                            f"{rel} no longer matches its inf2dbt-hash header: it was edited "
                            "after generation. Regenerate it with 'inf2dbt convert --force', "
                            "or remove the inf2dbt-hash line to take ownership of the file."
                        ),
                    )
                )
    return checked, diags
