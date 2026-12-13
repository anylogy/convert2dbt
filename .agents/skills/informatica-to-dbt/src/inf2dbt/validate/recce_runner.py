"""Gate 4B validator: Recce CI breaking-change SQL and lineage diff wrapper."""

from __future__ import annotations

import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from inf2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from inf2dbt.validate.dbt_validator import (
    SubprocessRunner,
    make_subprocess_runner,
    resolve_timeout,
)

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


@dataclass
class RecceValidationResult:
    recce_available: bool = False
    command_executed: str | None = None
    summary_output: str = ""
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(d.severity == ErrorSeverity.ERROR for d in self.diagnostics)


def run_recce_checks(
    dbt_dir: Path,
    *,
    state_path: Path | None = None,
    target_path: Path | None = None,
    recce_executable: str | None = None,
    timeout_s: float | None = None,
    runner: SubprocessRunner | None = None,
) -> RecceValidationResult:
    """Run `recce run` and surface failures as INF-VAL-003.

    Recce was requested by the caller, so a missing executable or a timeout is an INF-VAL-006
    ERROR (the gate did not run). The child gets DO_NOT_TRACK=1 and
    DBT_SEND_ANONYMOUS_USAGE_STATS=false and a timeout (timeout_s, else
    $INF2DBT_SUBPROCESS_TIMEOUT, else 900 s).
    """
    root = dbt_dir.expanduser().resolve()
    exec_path = recce_executable or shutil.which("recce")
    if exec_path is None:
        return RecceValidationResult(
            recce_available=False,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "INF-VAL-006",
                    source_artifact=str(root),
                    message=(
                        "NOT_RUN: Recce CLI not found; Gate 4B Recce check was requested "
                        "but did not run."
                    ),
                )
            ],
        )

    cmd = [exec_path, "run"]
    if state_path is not None:
        cmd.extend(["--state-path", str(state_path.expanduser().resolve())])
    if target_path is not None:
        cmd.extend(["--target-path", str(target_path.expanduser().resolve())])

    run_fn = runner or make_subprocess_runner(resolve_timeout(timeout_s))
    result = RecceValidationResult(recce_available=True, command_executed=" ".join(cmd))
    try:
        proc = run_fn(cmd, root)
    except subprocess.TimeoutExpired as exc:
        result.diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-VAL-006",
                source_artifact=str(root),
                message=f"NOT_RUN: Recce timed out after {exc.timeout} s: {' '.join(cmd)}",
            )
        )
        return result
    output = _ANSI_RE.sub("", ((proc.stdout or "") + "\n" + (proc.stderr or ""))).strip()
    result.summary_output = output

    if proc.returncode != 0:
        result.diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-VAL-003",
                source_artifact=str(root),
                message=f"Recce CI validation failed (exit {proc.returncode}): {output[-500:]}",
            )
        )
    return result
