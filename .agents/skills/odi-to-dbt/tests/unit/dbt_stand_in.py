from __future__ import annotations

import hashlib
import os
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

import odi2dbt.cli as odi_cli
from odi2dbt.state.ledger import detect_dbt_version
from odi2dbt.validate.dbt_validator import DbtValidationReport, validate_dbt_compile

_NOT_DBT_INPUT = frozenset(
    {"target", "logs", "dbt_packages", "package-lock.yml", ".odi2dbt", "airflow"}
)
_PASSED: dict[tuple[Any, ...], tuple[DbtValidationReport, str, bytes]] = {}


def _project_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for dirpath, dirnames, filenames in os.walk(root):
        here = Path(dirpath)
        if here == root:
            dirnames[:] = [d for d in dirnames if d not in _NOT_DBT_INPUT]
            filenames = [f for f in filenames if f not in _NOT_DBT_INPUT]
        dirnames.sort()
        for name in sorted(filenames):
            path = here / name
            digest.update(path.relative_to(root).as_posix().encode("utf-8") + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def replayed_dbt(monkeypatch: pytest.MonkeyPatch, *, replay: bool = True) -> list[str]:
    runs: list[str] = []

    def _run(
        dbt_dir: Path,
        *,
        command: str = "parse",
        select: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> DbtValidationReport:
        root = Path(dbt_dir).expanduser().resolve()
        args = tuple(sorted((k, str(v)) for k, v in kwargs.items() if k != "timeout_s"))
        key = (command, tuple(select or ()), args, _project_digest(root))
        manifest = root / "target" / "manifest.json"
        kept = _PASSED.get(key) if replay else None
        if kept is not None:
            report, old_root, manifest_bytes = kept
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_bytes(manifest_bytes.replace(old_root.encode(), str(root).encode()))
            runs.append("replayed")
            return replace(
                report,
                command=(report.command or "").replace(old_root, str(root)),
                stdout=report.stdout.replace(old_root, str(root)),
            )
        report = validate_dbt_compile(dbt_dir, command=command, select=select, **kwargs)
        runs.append("real")
        if report.status == "PASS" and not report.diagnostics and manifest.is_file():
            _PASSED[key] = (report, str(root), manifest.read_bytes())
        return report

    monkeypatch.setattr(odi_cli, "validate_dbt_compile", _run)
    return runs


def passing_dbt(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, tuple[str, ...]]]:
    calls: list[tuple[str, tuple[str, ...]]] = []
    version = detect_dbt_version()

    def _pass(
        dbt_dir: Path,
        *,
        command: str = "parse",
        select: Sequence[str] | None = None,
        **_kwargs: Any,
    ) -> DbtValidationReport:
        root = Path(dbt_dir).expanduser().resolve()
        assert (root / "dbt_project.yml").is_file(), f"no dbt project at {root}"
        calls.append((command, tuple(select or ())))
        return DbtValidationReport(
            status="PASS",
            command=f"dbt {command} --project-dir {root} (test stand-in)",
            dbt_version=version,
        )

    monkeypatch.setattr(odi_cli, "validate_dbt_compile", _pass)
    return calls
