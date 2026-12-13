"""Gate 4 validator: Recce PR lineage and schema-breaking-change runner.

Recce runs only when requested; then a missing binary, a missing baseline, or a timeout is
NOT_RUN (ODI-VAL-005 ERROR), never a silent pass.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.validate.dbt_validator import (
    SubprocessRunner,
    make_subprocess_runner,
    resolve_timeout,
)

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


@dataclass
class RecceReport:
    status: Literal["PASS", "FAIL", "NOT_RUN"]
    output: str = ""
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def executed(self) -> bool:
        return self.status != "NOT_RUN"

    @property
    def passed(self) -> bool:
        return self.status == "PASS"


def _not_run(root: Path, message: str) -> RecceReport:
    return RecceReport(
        status="NOT_RUN",
        output=message,
        diagnostics=[
            ConversionDiagnostic.from_code(
                "ODI-VAL-005", source_artifact=str(root), message=f"NOT_RUN: {message}"
            )
        ],
    )


def run_recce_checks(
    dbt_dir: Path,
    *,
    state_dir: Path | None = None,
    recce_executable: str | None = None,
    timeout_s: float | None = None,
    runner: SubprocessRunner | None = None,
) -> RecceReport:
    """Execute `recce run` against a baseline manifest; PASS, FAIL, or NOT_RUN."""
    root = dbt_dir.expanduser().resolve()
    recce_bin = recce_executable or shutil.which("recce")
    if not recce_bin or not Path(recce_bin).is_file():
        return _not_run(root, "recce binary not found; Gate 4 Recce check was requested but did not run.")
    base = (state_dir or (root / "target-base")).expanduser().resolve()
    if not (base / "manifest.json").is_file():
        return _not_run(root, f"baseline manifest.json not found at '{base}'; Recce diff did not run.")

    run_fn = runner or make_subprocess_runner(resolve_timeout(timeout_s))
    cmd = [recce_bin, "run", "--target-base-path", str(base)]
    try:
        proc = run_fn(cmd, root)
    except subprocess.TimeoutExpired as exc:
        return _not_run(root, f"recce run timed out after {exc.timeout} s.")
    except OSError as exc:
        return _not_run(root, f"cannot run recce: {exc}")
    combined = _ANSI_RE.sub("", (proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    if proc.returncode != 0:
        return RecceReport(
            status="FAIL",
            output=combined,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "ODI-VAL-003",
                    source_artifact=str(root),
                    message=f"Recce check failed (exit={proc.returncode}): {combined[-300:]}",
                )
            ],
        )
    return RecceReport(status="PASS", output=combined)
