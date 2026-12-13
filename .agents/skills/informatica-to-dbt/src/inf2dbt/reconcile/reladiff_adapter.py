"""Wrapper around OSS reladiff CLI for cross-database bisection value-level diffs."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from inf2dbt.convert.egress_guard import sanitize_diagnostic_text
from inf2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from inf2dbt.reconcile.query_builder import TableReconcileSpec
from inf2dbt.state.ledger import mask_diff_line

SubprocessRunner = Callable[[list[str]], subprocess.CompletedProcess[str]]


@dataclass
class ReladiffResult:
    reladiff_available: bool = False
    command: list[str] = field(default_factory=list)
    matched: bool = False
    mismatch_count: int = 0
    sample_lines: list[str] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _default_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


def _toml_str(value: str) -> str:
    """Serialize a TOML basic string safely (handles quotes, backslashes, control chars)."""
    return json.dumps(value, ensure_ascii=False)


def _resolve_shared_where(spec: TableReconcileSpec) -> str | None:
    """Resolve one shared WHERE predicate for reladiff CLI or fail closed on asymmetry.

    reladiff's TOML config rejects per-connection filter keys (such as ``1.where`` / ``2.where``)
    and applies the single run-level ``where`` predicate identically to both compared tables.
    """
    src_filter = (spec.source_filter or "").strip() or None
    tgt_filter = (spec.target_filter or "").strip() or None
    if src_filter == tgt_filter:
        return src_filter
    if src_filter is None:
        detail = "sets target_filter without a matching source_filter"
    elif tgt_filter is None:
        detail = "sets source_filter without a matching target_filter"
    else:
        detail = "sets different source_filter and target_filter"
    raise ValueError(
        f"reladiff CLI supports only a single shared 'where' filter applied to both tables, "
        f"but model '{spec.model_name}' {detail}. "
        "Set identical source_filter and target_filter, use the DuckDB/SQL reconcile engine, "
        "or compare against a filtered database view."
    )


def render_reladiff_config(
    spec: TableReconcileSpec,
    *,
    run_name: str = "reconcile",
) -> str:
    """Render a reladiff TOML config placing connection URIs outside process argv."""
    shared_where = _resolve_shared_where(spec)
    src_uri = spec.source_connection or "duckdb:///:memory:"
    tgt_uri = spec.target_connection or "duckdb:///:memory:"
    lines = [
        f"[run.{run_name}]",
        f"1.database = {_toml_str(src_uri)}",
        f"1.table = {_toml_str(spec.source_table)}",
        f"2.database = {_toml_str(tgt_uri)}",
        f"2.table = {_toml_str(spec.target_table)}",
    ]
    if shared_where:
        lines.append(f"where = {_toml_str(shared_where)}")
    return "\n".join(lines) + "\n"


@contextmanager
def _reladiff_config_file(
    spec: TableReconcileSpec,
    *,
    run_name: str = "reconcile",
) -> Iterator[Path]:
    """Create a 0600 temporary TOML file holding reladiff connection URIs and unlink on exit."""
    config_text = render_reladiff_config(spec, run_name=run_name)
    fd, raw_path = tempfile.mkstemp(prefix="inf2dbt-reladiff-", suffix=".toml")
    path = Path(raw_path)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(config_text)
    except Exception:
        path.unlink(missing_ok=True)
        raise
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def _sanitize_reladiff_stderr(stderr: str) -> str:
    """Drop diff-like rows and redact credentials, DSNs, and PII from captured stderr."""
    if not stderr:
        return ""
    kept = [
        ln
        for ln in stderr.splitlines()
        if ln.strip() and not ln.lstrip().startswith(("-", "+", "!"))
    ]
    return sanitize_diagnostic_text("\n".join(kept)).strip()


def build_reladiff_command(
    spec: TableReconcileSpec,
    *,
    executable: str = "reladiff",
    compare_columns: list[str] | None = None,
    config_path: Path | str | None = None,
    run_name: str = "reconcile",
) -> list[str]:
    """Assemble a credential-free reladiff CLI invocation referencing a --conf TOML file."""
    conf = str(config_path) if config_path is not None else "reladiff.toml"
    cmd = [
        executable,
        "--conf",
        conf,
        "--run",
        run_name,
    ]
    for key in spec.join_columns:
        cmd.extend(["-k", key])
    for col in compare_columns or []:
        cmd.extend(["-c", col])
    cmd.extend(["--limit", str(spec.sample_limit), "--stats"])
    return cmd


def run_reladiff(
    spec: TableReconcileSpec,
    *,
    compare_columns: list[str] | None = None,
    reladiff_executable: str | None = None,
    runner: SubprocessRunner | None = None,
    show_sample_values: bool = False,
) -> ReladiffResult:
    """Execute OSS reladiff for cross-engine keyed value diffs, emitting INF-REC-003 on diffs."""
    exec_path = reladiff_executable or shutil.which("reladiff")
    if exec_path is None:
        return ReladiffResult(
            reladiff_available=False,
            matched=False,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "INF-REC-003",
                    source_artifact=spec.model_name,
                    severity=ErrorSeverity.INFO,
                    message=(
                        f"reladiff CLI not installed; fall back to local DuckDB pushdown "
                        f"for model '{spec.model_name}'."
                    ),
                )
            ],
        )

    run_fn = runner or _default_runner
    with _reladiff_config_file(spec) as conf_path:
        cmd = build_reladiff_command(
            spec,
            executable=exec_path,
            compare_columns=compare_columns,
            config_path=conf_path,
        )
        try:
            proc = run_fn(cmd)
        except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
            safe_err = sanitize_diagnostic_text(str(exc))[:400]
            return ReladiffResult(
                reladiff_available=True,
                command=cmd,
                matched=False,
                mismatch_count=1,
                sample_lines=[],
                diagnostics=[
                    ConversionDiagnostic.from_code(
                        "INF-REC-003",
                        source_artifact=spec.model_name,
                        message=f"reladiff failed for '{spec.model_name}': {safe_err}",
                    )
                ],
            )

    stdout_lines = [ln for ln in (proc.stdout or "").splitlines() if ln.strip()]
    diff_lines = [ln for ln in stdout_lines if ln.startswith(("-", "+", "!"))]

    if proc.returncode == 0 and not diff_lines:
        return ReladiffResult(
            reladiff_available=True,
            command=cmd,
            matched=True,
            mismatch_count=0,
            sample_lines=[],
            diagnostics=[],
        )

    mismatch_count = max(len(diff_lines), 1 if proc.returncode != 0 else 0)
    raw_samples = diff_lines[: spec.sample_limit]
    samples = raw_samples if show_sample_values else [mask_diff_line(ln) for ln in raw_samples]
    redacted_stderr = _sanitize_reladiff_stderr(proc.stderr or "")
    if diff_lines:
        msg = f"reladiff detected {mismatch_count} mismatched row(s) for '{spec.model_name}'."
    else:
        msg = f"reladiff failed for '{spec.model_name}' (exit {proc.returncode})."
    if redacted_stderr:
        msg = f"{msg} {redacted_stderr[:400]}"
    return ReladiffResult(
        reladiff_available=True,
        command=cmd,
        matched=False,
        mismatch_count=mismatch_count,
        sample_lines=samples,
        diagnostics=[
            ConversionDiagnostic.from_code(
                "INF-REC-003",
                source_artifact=spec.model_name,
                message=msg,
            )
        ],
    )


def has_reladiff_installed() -> bool:
    return shutil.which("reladiff") is not None or Path("/usr/local/bin/reladiff").is_file()
