"""Validate gate: generated files must still match their provenance content hash (#75).

``convert`` stamps every generated file with a ``Content-SHA256`` header over its content.
A file whose header no longer matches was edited after generation, so the code that
``validate`` would check is not the code that ``convert`` produced from the signed approval.
Such a file fails validation (``ODI-VAL-009``) until it is regenerated, or until a person
removes the header line to take ownership of it.
"""

from __future__ import annotations

import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Literal

from odi2dbt.convert.dbt_emitter import (
    ProvenanceHeader,
    has_stale_content_hash,
    parse_provenance_header,
)
from odi2dbt.core import escaping
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import MappingIR, PackageIR

_SCAN_SUFFIXES: frozenset[str] = frozenset({".sql", ".yml", ".yaml", ".py"})
_SKIP_DIRS: frozenset[str] = frozenset(
    {"target", "dbt_packages", "vendor", "logs", ".git", ".odi2dbt", ".dbt", "__pycache__", ".venv"}
)
_HEX_RE = re.compile(r"^[0-9a-f]+$")
_MIN_SOURCE_SHA_PREFIX = 12


class DriftStatus(StrEnum):
    CLEAN = "clean"
    EDITED = "edited"
    STALE = "stale"
    STALE_EDITED = "stale+edited"
    NO_HEADER = "no-header"


DRIFTING_STATUSES: frozenset[DriftStatus] = frozenset(
    {DriftStatus.EDITED, DriftStatus.STALE, DriftStatus.STALE_EDITED}
)


def classify_drift_status(*, has_header: bool, edited: bool, stale: bool) -> DriftStatus:
    """Map header presence, content-hash match, and IR source_sha256 match to DriftStatus."""
    if not has_header:
        return DriftStatus.NO_HEADER
    if stale and edited:
        return DriftStatus.STALE_EDITED
    if stale:
        return DriftStatus.STALE
    if edited:
        return DriftStatus.EDITED
    return DriftStatus.CLEAN


def _norm_name(value: str) -> str:
    return re.sub(r"[\s|]+", " ", escaping.unescape_jinja_text(value)).strip().lower()


def _source_sha_matches(header_sha: str, current_sha: str) -> bool:
    """Prefix-aware fail-closed comparison between header SHA256 and IR source_sha256."""
    hdr = header_sha.strip().lower()
    cur = current_sha.strip().lower()
    if len(hdr) < _MIN_SOURCE_SHA_PREFIX or not _HEX_RE.fullmatch(hdr):
        return False
    if not cur or not _HEX_RE.fullmatch(cur) or len(hdr) > len(cur):
        return False
    return cur.startswith(hdr)


@dataclass(frozen=True)
class IrSourceIndex:
    """Normalized lookup table of current IR source_sha256 hashes for drift staleness checks."""

    mappings: dict[tuple[str, str], frozenset[str]]
    reusables: dict[tuple[str, str], frozenset[str]]
    packages: dict[tuple[str, str], frozenset[str]] = field(default_factory=dict)

    @classmethod
    def from_ir(
        cls,
        mappings: Sequence[MappingIR],
        reusable_mappings: Sequence[MappingIR] = (),
        packages: Sequence[PackageIR] = (),
    ) -> IrSourceIndex:
        map_buckets: dict[tuple[str, str], set[str]] = {}
        for m in mappings:
            folder = m.folder_name or m.project_name or "DEFAULT"
            key = (_norm_name(folder), _norm_name(m.mapping_name))
            map_buckets.setdefault(key, set()).add((m.source_sha256 or "").strip().lower())

        rm_buckets: dict[tuple[str, str], set[str]] = {}
        for rm in reusable_mappings:
            folder = rm.folder_name or rm.project_name or "DEFAULT"
            key = (_norm_name(folder), _norm_name(rm.mapping_name))
            rm_buckets.setdefault(key, set()).add((rm.source_sha256 or "").strip().lower())

        pkg_buckets: dict[tuple[str, str], set[str]] = {}
        for pkg in packages:
            key = (_norm_name(pkg.folder_name or "DEFAULT"), _norm_name(pkg.package_name))
            pkg_buckets.setdefault(key, set()).add((pkg.source_sha256 or "").strip().lower())

        return cls(
            mappings={k: frozenset(v) for k, v in map_buckets.items()},
            reusables={k: frozenset(v) for k, v in rm_buckets.items()},
            packages={k: frozenset(v) for k, v in pkg_buckets.items()},
        )

    def lookup(self, header: ProvenanceHeader) -> tuple[str, frozenset[str] | None]:
        """Return (artifact label, matching IR source_sha256 set or None if absent from IR)."""
        folder_norm = _norm_name(header.folder or "DEFAULT")
        if header.reusable_mapping:
            label = (
                f"{header.folder}/{header.reusable_mapping}"
                if header.folder
                else header.reusable_mapping
            )
            rm_norm = _norm_name(header.reusable_mapping)
            key = (folder_norm, rm_norm)
            if key in self.reusables:
                return label, self.reusables[key]
            if not header.folder:
                found_rm: set[str] = set()
                for (_f, name), shas in self.reusables.items():
                    if name == rm_norm:
                        found_rm.update(shas)
                if found_rm:
                    return label, frozenset(found_rm)
            return label, None

        if header.mapping:
            label = f"{header.folder}/{header.mapping}" if header.folder else header.mapping
            map_norm = _norm_name(header.mapping)
            key = (folder_norm, map_norm)
            if key in self.mappings:
                return label, self.mappings[key]
            if not header.folder:
                found_m: set[str] = set()
                for (_f, name), shas in self.mappings.items():
                    if name == map_norm:
                        found_m.update(shas)
                if found_m:
                    return label, frozenset(found_m)
            return label, None

        if header.package:  # the DAG of a package with several mappings
            label = f"{header.folder}/{header.package}" if header.folder else header.package
            return label, self.packages.get((folder_norm, _norm_name(header.package)))

        return "", None


@dataclass(frozen=True)
class DriftEntry:
    path: str
    root: Literal["dbt_dir", "airflow_dags_dir"]
    status: DriftStatus
    source_artifact: str = ""
    header_source_sha256: str = ""
    ir_source_sha256: str = ""
    reason: str = ""

    def to_row(self) -> dict[str, str]:
        return {
            "path": self.path,
            "status": self.status.value,
            "root": self.root,
            "source_artifact": self.source_artifact or "-",
            "header_source_sha256": self.header_source_sha256 or "-",
            "ir_source_sha256": self.ir_source_sha256 or "-",
            "reason": self.reason or "-",
        }


@dataclass(frozen=True)
class DriftReport:
    dbt_dir: Path
    airflow_dags_dir: Path | None
    ir_dir: Path | None
    entries: tuple[DriftEntry, ...]

    @property
    def counts(self) -> dict[DriftStatus, int]:
        out = {status: 0 for status in DriftStatus}
        for entry in self.entries:
            out[entry.status] += 1
        return out

    @property
    def tracked_count(self) -> int:
        return sum(1 for entry in self.entries if entry.status != DriftStatus.NO_HEADER)

    @property
    def has_drift(self) -> bool:
        return any(entry.status in DRIFTING_STATUSES for entry in self.entries)


def _artifact_label(header: ProvenanceHeader) -> str:
    if header.reusable_mapping:
        return (
            f"{header.folder}/{header.reusable_mapping}"
            if header.folder
            else header.reusable_mapping
        )
    if header.mapping:
        return f"{header.folder}/{header.mapping}" if header.folder else header.mapping
    if header.datastore:
        return header.datastore
    if header.package:
        return f"{header.folder}/{header.package}" if header.folder else header.package
    return ""


def _walk_artifact_files(base: Path) -> list[tuple[Path, str]]:
    found: list[tuple[Path, str]] = []
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        dirnames[:] = sorted(
            d for d in dirnames if d not in _SKIP_DIRS and not (Path(dirpath) / d).is_symlink()
        )
        for filename in sorted(filenames):
            path = Path(dirpath) / filename
            if path.suffix.lower() not in _SCAN_SUFFIXES or path.is_symlink() or not path.is_file():
                continue
            found.append((path, path.relative_to(base).as_posix()))
    return found


def audit_drift(
    dbt_dir: Path,
    *,
    airflow_dags_dir: Path | None = None,
    ir_dir: Path | None = None,
    ir_index: IrSourceIndex | None = None,
) -> DriftReport:
    """Read-only drift audit of generated .sql/.yml/.yaml/.py artifacts."""
    dbt_root = Path(dbt_dir).expanduser().resolve()
    dags_root = Path(airflow_dags_dir).expanduser().resolve() if airflow_dags_dir else None
    ir_root = Path(ir_dir).expanduser().resolve() if ir_dir else None

    scan_roots: list[tuple[Literal["dbt_dir", "airflow_dags_dir"], Path]] = [("dbt_dir", dbt_root)]
    if dags_root is not None:
        scan_roots.append(("airflow_dags_dir", dags_root))

    seen: set[Path] = set()
    entries: list[DriftEntry] = []

    for root_kind, base in scan_roots:
        for path, rel_posix in _walk_artifact_files(base):
            resolved = path.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)

            text = path.read_text(encoding="utf-8", errors="replace")
            header = parse_provenance_header(text)
            if not header.has_hash_marker:
                entries.append(
                    DriftEntry(
                        path=rel_posix,
                        root=root_kind,
                        status=DriftStatus.NO_HEADER,
                        reason="missing Content-SHA256 provenance header",
                    )
                )
                continue

            edited = not header.hash_valid
            stale = False
            artifact = _artifact_label(header)
            ir_sha_display = ""
            reasons: list[str] = []
            if edited:
                reasons.append("content hash differs from Content-SHA256 header")

            if ir_index is not None and header.source_sha256:
                label, current_shas = ir_index.lookup(header)
                if label:
                    artifact = label
                if current_shas is None:
                    stale = True
                    reasons.append(f"source artifact '{artifact or '-'}' not found in current IR")
                else:
                    non_empty = sorted(s for s in current_shas if s)
                    ir_sha_display = ",".join(non_empty)
                    if not non_empty or not any(
                        _source_sha_matches(header.source_sha256, sha) for sha in non_empty
                    ):
                        stale = True
                        reasons.append("header SHA256 differs from current IR source_sha256")

            status = classify_drift_status(has_header=True, edited=edited, stale=stale)
            entries.append(
                DriftEntry(
                    path=rel_posix,
                    root=root_kind,
                    status=status,
                    source_artifact=artifact,
                    header_source_sha256=header.source_sha256,
                    ir_source_sha256=ir_sha_display,
                    reason="; ".join(reasons),
                )
            )

    return DriftReport(
        dbt_dir=dbt_root,
        airflow_dags_dir=dags_root,
        ir_dir=ir_root,
        entries=tuple(entries),
    )


def check_provenance_hashes(root: Path) -> tuple[int, list[ConversionDiagnostic]]:
    """Return (files checked, ODI-VAL-009 diagnostics) for generated files under ``root``."""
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
            if has_stale_content_hash(text):
                rel = path.relative_to(base).as_posix()
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-VAL-009",
                        source_artifact=rel,
                        target_path=Path(rel),
                        message=(
                            f"{rel} no longer matches its Content-SHA256 header: it was edited "
                            "after generation. Regenerate it with 'odi2dbt convert --force', "
                            "or remove the Content-SHA256 line to take ownership of the file."
                        ),
                    )
                )
    return checked, diags
