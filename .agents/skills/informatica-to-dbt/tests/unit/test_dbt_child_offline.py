from __future__ import annotations

import subprocess

import pytest

from inf2dbt.validate.dbt_validator import find_dbt_executable, subprocess_env


def test_dbt_child_env_routes_every_proxy_to_a_dead_local_port() -> None:
    env = subprocess_env()
    for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        assert env[key] == "http://127.0.0.1:9"
    assert env["NO_PROXY"] == env["no_proxy"] == "localhost,127.0.0.1,::1"
    assert env["DO_NOT_TRACK"] == "1"


def test_real_dbt_version_cannot_reach_pypi(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NO_PROXY", "*")
    exe = find_dbt_executable()
    if exe is None:
        pytest.fail("dbt-core v1 is required for this test (see CLAUDE.md)")
    proc = subprocess.run(
        [exe, "--version"], capture_output=True, text=True, timeout=120, env=subprocess_env()
    )
    out = proc.stdout + proc.stderr
    assert "installed:" in out
    assert "Up to date" not in out
    assert "could not be determined" in out
