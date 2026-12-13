"""Gate 3 validator: dbt-core v1 (latest 1.x) parse (and optional compile) with a timeout and no telemetry.

Fail closed: a missing dbt executable, an unsupported version, a missing adapter, a missing
profile source, or a timeout is NOT_RUN (ODI-VAL-005 ERROR), and any non-zero dbt exit is FAIL
(ODI-VAL-003). A non-zero exit is never turned into PASS.
dbt always gets an explicit --profiles-dir (the offline DuckDB stub profile or the caller's
directory), so it never falls back to ~/.dbt, $DBT_PROFILES_DIR or ./profiles.yml, which may
point at a production database.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sysconfig
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Literal

import yaml

from odi2dbt.convert.dbt_packages import check_project_packages
from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import MappingIR
from odi2dbt.validate.offline_sql import clean_text, materialize_source_stubs_file

GateStatus = Literal["PASS", "FAIL", "NOT_RUN"]
SubprocessRunner = Callable[[list[str], Path], subprocess.CompletedProcess[str]]

REQUIRED_DBT_MAJOR = 1
MIN_DBT_MINOR = 8
DEFAULT_DBT_TIMEOUT_S = 900.0
TIMEOUT_ENV_VAR = "ODI2DBT_SUBPROCESS_TIMEOUT"
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_VERSION_RE = re.compile(
    r"(?:installed:\s*|\bdbt(?:-core|-fusion)?\s+(?:version\s+)?)v?(\d+)\.(\d+)\.(\d+)",
    re.IGNORECASE,
)
_ADAPTER_MISSING_RE = re.compile(
    r"(?:adapter|plugin)[^\n]{0,80}(?:not (?:found|installed|available|supported)|unsupported|"
    r"could not (?:find|load))|(?:unsupported|unknown|invalid)[^\n]{0,40}(?:adapter|adapter type|"
    r"profile type)|no module named ['\"]?dbt\.adapters",
    re.IGNORECASE,
)


@dataclass
class DbtValidationReport:
    status: GateStatus
    command: str | None = None
    dbt_version: str | None = None
    stdout: str = ""
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def executed(self) -> bool:
        return self.status != "NOT_RUN"

    @property
    def passed(self) -> bool:
        return self.status == "PASS"


_DEAD_PROXY = "http://127.0.0.1:9"
_PROXY_ENV_KEYS = (
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"
)
_LOCAL_HOSTS = "localhost,127.0.0.1,::1"


def subprocess_env() -> dict[str, str]:
    """Environment for dbt / Recce child processes: no telemetry, no version check."""
    env = dict(os.environ)
    env["DO_NOT_TRACK"] = "1"
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DBT_VERSION_CHECK"] = "false"
    env["DBT_DISABLE_VERSION_CHECK"] = "true"
    # `dbt --version` asks pypi.org for the latest release whatever DBT_VERSION_CHECK says,
    # and adapters may fetch too: a dead local proxy keeps every dbt child off the network.
    for key in _PROXY_ENV_KEYS:
        env[key] = _DEAD_PROXY
    env["NO_PROXY"] = env["no_proxy"] = _LOCAL_HOSTS
    env["RECCE_ANONYMOUS_TRACKING"] = "false"
    env["RECCE_DISABLE_TELEMETRY"] = "1"
    return env


def resolve_timeout(timeout_s: float | None) -> float:
    if timeout_s is not None and timeout_s > 0:
        return float(timeout_s)
    raw = os.environ.get(TIMEOUT_ENV_VAR)
    try:
        value = float(raw) if raw else DEFAULT_DBT_TIMEOUT_S
    except ValueError:
        return DEFAULT_DBT_TIMEOUT_S
    return value if value > 0 else DEFAULT_DBT_TIMEOUT_S


def make_subprocess_runner(timeout_s: float) -> SubprocessRunner:
    def _run(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_s,
            env=subprocess_env(),
        )

    return _run


def find_dbt_executable(explicit: str | None = None) -> str | None:
    """Explicit path (must exist), else $DBT_EXECUTABLE, this venv, PATH, ~/.local/bin/dbt.

    The venv's own dbt is the pinned runtime stack (install_offline.sh INSTALL_RUNTIME=1), so
    it wins over any other dbt on PATH. check_airgap_ready.sh searches in the same order.
    """
    if explicit:
        return explicit if Path(explicit).is_file() else None
    for cand in (
        os.environ.get("DBT_EXECUTABLE"),
        str(Path(sysconfig.get_path("scripts")) / "dbt"),
        shutil.which("dbt"),
        str(Path.home() / ".local" / "bin" / "dbt"),
    ):
        if cand and Path(cand).is_file():
            return str(cand)
    return None


def parse_dbt_version(output: str) -> tuple[int, int, int] | None:
    match = _VERSION_RE.search(_ANSI_RE.sub("", output or ""))
    if not match:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def _not_run(root: Path, message: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        "ODI-VAL-005", source_artifact=str(root), message=f"NOT_RUN: {message}"
    )


def profile_source_problem(profiles_dir: Path | None, offline_stubs: bool) -> str | None:
    """Return why dbt has no explicit profile source, or None when it has one."""
    if profiles_dir is None:
        if offline_stubs:
            return None
        return (
            "no dbt profile was given: pass --offline-stubs (a temporary DuckDB stub profile) or "
            "--profiles-dir <dir> (a profiles.yml for a non-production target); validate never "
            "uses ~/.dbt, $DBT_PROFILES_DIR or a profiles.yml in the working directory."
        )
    if not (profiles_dir / "profiles.yml").is_file():
        return f"--profiles-dir {profiles_dir} has no profiles.yml."
    return None


def check_dbt_version(
    exec_path: str, root: Path, run_fn: SubprocessRunner
) -> tuple[str | None, ConversionDiagnostic | None]:
    try:
        proc = run_fn([exec_path, "--version"], root)
    except subprocess.TimeoutExpired:
        return None, _not_run(root, f"'{exec_path} --version' timed out.")
    except OSError as exc:
        return None, _not_run(root, f"cannot run '{exec_path} --version': {exc}")
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    version = parse_dbt_version(output)
    if version is None:
        return None, _not_run(
            root,
            f"cannot read the dbt version from '{exec_path} --version' (exit {proc.returncode}): "
            f"{clean_text(output, 200)}",
        )
    text = ".".join(str(v) for v in version)
    if version[0] != REQUIRED_DBT_MAJOR or version[1] < MIN_DBT_MINOR:
        return text, _not_run(
            root,
            f"dbt {text} at '{exec_path}' is not supported; dbt-core v{REQUIRED_DBT_MAJOR} "
            f"(>={REQUIRED_DBT_MAJOR}.{MIN_DBT_MINOR}, latest 1.x) is required.",
        )
    return text, None


def _profile_name(root: Path) -> str:
    try:
        doc = load_yaml_strict(root / "dbt_project.yml") or {}
    except (OSError, yaml.YAMLError, DuplicateKeyError):
        doc = {}
    if isinstance(doc, dict) and doc.get("profile"):
        return str(doc["profile"])
    return "corporate_dwh"


def _declared_local_packages(root: Path) -> list[str]:
    names: list[str] = []
    for file_name in ("packages.yml", "dependencies.yml"):
        dep_file = root / file_name
        if not dep_file.is_file():
            continue
        try:
            data = load_yaml_strict(dep_file) or {}
        except (OSError, yaml.YAMLError, DuplicateKeyError):
            return []
        if not isinstance(data, dict):
            return []
        for entry in data.get("packages") or []:
            if (
                isinstance(entry, dict)
                and set(entry) == {"local"}
                and isinstance(entry["local"], str)
            ):
                names.append(PurePosixPath(entry["local"]).name)
    return names


def _ensure_local_dbt_deps(
    exec_path: str,
    root: Path,
    profiles_dir: Path | None,
    run_fn: SubprocessRunner,
    version: str | None,
) -> DbtValidationReport | None:
    local_pkgs = _declared_local_packages(root)
    if not local_pkgs or all((root / "dbt_packages" / name).is_dir() for name in local_pkgs):
        return None
    if check_project_packages(root, packages_mode="local"):
        return None
    deps_cmd = [exec_path, "deps", "--project-dir", str(root)]
    if profiles_dir is not None:
        deps_cmd.extend(["--profiles-dir", str(profiles_dir)])
    cmd_text = " ".join(deps_cmd)
    try:
        proc = run_fn(deps_cmd, root)
    except subprocess.TimeoutExpired as exc:
        return DbtValidationReport(
            status="NOT_RUN",
            command=cmd_text,
            dbt_version=version,
            diagnostics=[_not_run(root, f"dbt deps timed out after {exc.timeout} s.")],
        )
    except OSError as exc:
        return DbtValidationReport(
            status="NOT_RUN",
            command=cmd_text,
            dbt_version=version,
            diagnostics=[_not_run(root, f"cannot run dbt deps: {exc}")],
        )
    if proc.returncode != 0:
        combined = _ANSI_RE.sub("", (proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
        return DbtValidationReport(
            status="FAIL",
            command=cmd_text,
            dbt_version=version,
            stdout=combined,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "ODI-VAL-003",
                    source_artifact=str(root),
                    severity=ErrorSeverity.ERROR,
                    message=f"dbt deps failed (exit {proc.returncode}): {clean_text(combined)}",
                )
            ],
        )
    return None


def validate_dbt_compile(
    dbt_dir: Path,
    *,
    mappings: list[MappingIR] | None = None,
    offline_stubs: bool = True,
    dbt_executable: str | None = None,
    command: Literal["parse", "compile"] = "parse",
    profiles_dir: Path | None = None,
    timeout_s: float | None = None,
    runner: SubprocessRunner | None = None,
    select: Sequence[str] | None = None,
) -> DbtValidationReport:
    """Run `dbt parse` or `dbt compile`; return PASS, FAIL, or NOT_RUN (never a silent pass)."""
    del mappings
    root = dbt_dir.expanduser().resolve()
    exec_path = find_dbt_executable(dbt_executable)
    if exec_path is None:
        where = f"'{dbt_executable}'" if dbt_executable else "$DBT_EXECUTABLE, PATH, ~/.local/bin"
        return DbtValidationReport(
            status="NOT_RUN",
            diagnostics=[_not_run(root, f"dbt executable not found ({where}); Gate 3 dbt {command} did not run.")],
        )
    run_fn = runner or make_subprocess_runner(resolve_timeout(timeout_s))
    version, version_diag = check_dbt_version(exec_path, root, run_fn)
    if version_diag is not None:
        return DbtValidationReport(status="NOT_RUN", dbt_version=version, diagnostics=[version_diag])
    profiles_dir = profiles_dir.expanduser().resolve() if profiles_dir is not None else None
    profile_problem = profile_source_problem(profiles_dir, offline_stubs)
    if profile_problem is not None:
        return DbtValidationReport(
            status="NOT_RUN",
            dbt_version=version,
            diagnostics=[_not_run(root, f"{profile_problem} Gate 3 dbt {command} did not run.")],
        )

    with tempfile.TemporaryDirectory(prefix="odi2dbt_val_") as tmp:
        tmp_path = Path(tmp)
        prof_dir = profiles_dir
        if prof_dir is None and offline_stubs:
            db_file = tmp_path / "stubs.duckdb"
            materialize_source_stubs_file(root, db_file)
            profiles = {
                _profile_name(root): {
                    "target": "dev",
                    "outputs": {"dev": {"type": "duckdb", "path": str(db_file), "threads": 1}},
                }
            }
            (tmp_path / "profiles.yml").write_text(yaml.safe_dump(profiles), encoding="utf-8")
            prof_dir = tmp_path
        deps_report = _ensure_local_dbt_deps(exec_path, root, prof_dir, run_fn, version)
        if deps_report is not None:
            return deps_report
        cmd = [exec_path, command, "--project-dir", str(root)]
        if prof_dir is not None:
            cmd += ["--profiles-dir", str(prof_dir)]
        selected = [s.strip() for s in (select or ()) if s and s.strip()]
        if command == "compile" and selected:
            cmd += ["--select", *selected]
        cmd_text = " ".join(cmd)
        try:
            proc = run_fn(cmd, root)
        except subprocess.TimeoutExpired as exc:
            return DbtValidationReport(
                status="NOT_RUN",
                command=cmd_text,
                dbt_version=version,
                diagnostics=[_not_run(root, f"dbt {command} timed out after {exc.timeout} s.")],
            )
        except OSError as exc:
            return DbtValidationReport(
                status="NOT_RUN",
                command=cmd_text,
                dbt_version=version,
                diagnostics=[_not_run(root, f"cannot run dbt {command}: {exc}")],
            )

    combined = _ANSI_RE.sub("", (proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    if proc.returncode == 0:
        return DbtValidationReport(status="PASS", command=cmd_text, dbt_version=version, stdout=combined)
    if _ADAPTER_MISSING_RE.search(combined):
        return DbtValidationReport(
            status="NOT_RUN",
            command=cmd_text,
            dbt_version=version,
            stdout=combined,
            diagnostics=[
                _not_run(
                    root,
                    f"dbt adapter for the {'offline DuckDB stub' if offline_stubs else 'configured'} "
                    f"profile is not available (exit {proc.returncode}): {clean_text(combined, 400)}",
                )
            ],
        )
    return DbtValidationReport(
        status="FAIL",
        command=cmd_text,
        dbt_version=version,
        stdout=combined,
        diagnostics=[
            ConversionDiagnostic.from_code(
                "ODI-VAL-003",
                source_artifact=str(root),
                severity=ErrorSeverity.ERROR,
                message=f"dbt {command} failed (exit {proc.returncode}): {clean_text(combined)}",
            )
        ],
    )
