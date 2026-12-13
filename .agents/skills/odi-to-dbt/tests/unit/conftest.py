from __future__ import annotations

import os
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest

from odi2dbt.validate import dbt_validator

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "odi"


@pytest.fixture(scope="session")
def odi_fixtures_dir() -> Path:
    assert ODI_FIXTURES_DIR.is_dir(), f"Missing ODI fixtures dir: {ODI_FIXTURES_DIR}"
    return ODI_FIXTURES_DIR


@pytest.fixture(scope="session", autouse=True)
def _probe_each_dbt_version_once() -> Iterator[None]:
    real_make_runner = dbt_validator.make_subprocess_runner
    real_subprocess_run = subprocess.run
    probes: dict[tuple[str, int, int], subprocess.CompletedProcess[str]] = {}

    def make_runner(timeout_s: float) -> dbt_validator.SubprocessRunner:
        run = real_make_runner(timeout_s)

        def _run(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
            if list(cmd[1:]) != ["--version"] or subprocess.run is not real_subprocess_run:
                return run(cmd, cwd)
            try:
                st = os.stat(cmd[0])
            except OSError:
                return run(cmd, cwd)
            key = (os.path.realpath(cmd[0]), st.st_mtime_ns, st.st_size)
            if key not in probes:
                proc = run(cmd, cwd)
                if proc.returncode != 0:
                    return proc
                probes[key] = proc
            return probes[key]

        return _run

    patch = pytest.MonkeyPatch()
    patch.setattr(dbt_validator, "make_subprocess_runner", make_runner)
    yield
    patch.undo()
