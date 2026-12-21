"""Find the dbt executable, read its version, and build its offline environment.

Kept apart from dbt_validator so that the ledger can look up the dbt version without
loading the SQL parser.
"""

from __future__ import annotations

import os
import re
import shutil
import sysconfig
from pathlib import Path

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_VERSION_RE = re.compile(
    r"(?:installed:\s*|\bdbt(?:-core|-fusion)?\s+(?:version\s+)?)v?(\d+)\.(\d+)\.(\d+)",
    re.IGNORECASE,
)
_PROXY_ENV_KEYS = (
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"
)
_DEAD_PROXY = "http://127.0.0.1:9"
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
