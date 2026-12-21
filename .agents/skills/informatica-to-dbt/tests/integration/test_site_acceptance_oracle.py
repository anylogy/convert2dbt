"""Integration test running scripts/site_acceptance.py oracle-smoke against Oracle Free."""

from __future__ import annotations

import functools
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest
from oracle_harness import oracle_parity_session, resolve_oracle_config

SKILL_DIR = Path(__file__).resolve().parents[2]
SCRIPT_PATH = SKILL_DIR / "scripts" / "site_acceptance.py"
DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
    "DBT_DISABLE_VERSION_CHECK": "true",
}
_ORACLE_ENV_SUFFIXES = (
    "DSN",
    "USER",
    "PASSWORD",
    "WALLET_DIR",
    "SOURCE_DSN",
    "TARGET_DSN",
    "SOURCE_USER",
    "TARGET_USER",
    "SOURCE_PASSWORD",
    "TARGET_PASSWORD",
)


def _load_mod() -> ModuleType:
    spec = importlib.util.spec_from_file_location("site_acceptance", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["site_acceptance"] = mod
    spec.loader.exec_module(mod)
    return mod


SA = _load_mod()


@functools.lru_cache(maxsize=1)
def _require_dbt_v1() -> str:
    ctx = SA.load_skill_context(SKILL_DIR)
    exe = ctx.find_dbt_executable()
    assert exe is not None, "dbt-core v1 executable must be installed (no skips allowed)"
    proc = subprocess.run(
        [exe, "--version"],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    assert proc.returncode == 0 and "installed: 1." in output, (
        f"Expected dbt-core 1.x, got rc={proc.returncode}:\n{output}"
    )
    return exe


def test_site_acceptance_oracle_smoke_refuses_23_and_passes_on_19(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = resolve_oracle_config(_require_dbt_v1)
    ctx = SA.load_skill_context(SKILL_DIR)
    work_dir = tmp_path / "work"

    with oracle_parity_session(cfg, ()) as (conn, scratch_user, scratch_password):
        for suffix in _ORACLE_ENV_SUFFIXES:
            monkeypatch.delenv(f"{ctx.env_prefix}_ORACLE_{suffix}", raising=False)
            if suffix not in ("DSN", "USER", "PASSWORD", "WALLET_DIR"):
                monkeypatch.delenv(f"ORACLE_{suffix}", raising=False)
        monkeypatch.delenv("TNS_ADMIN", raising=False)
        monkeypatch.setenv("ORACLE_DSN", cfg.dsn)
        monkeypatch.setenv("ORACLE_USER", scratch_user)
        monkeypatch.setenv("ORACLE_PASSWORD", scratch_password)
        monkeypatch.setenv("ORA_PYTHON_DRIVER_TYPE", "thin")

        argv = [
            "oracle-smoke",
            "--work-dir",
            str(work_dir),
            "--schema",
            scratch_user,
            "--allow-create-tables",
        ]
        rc_refused = SA.main(argv, skill_dir=SKILL_DIR)
        refused_report = json.loads((work_dir / "report.json").read_text(encoding="utf-8"))
        refused_step = refused_report["steps"]["oracle-smoke"]
        assert rc_refused == 1, refused_step
        assert refused_step["status"] == "FAIL"
        assert "Oracle version 19.x required" in refused_step["reason"]
        assert refused_step["db_version"] and refused_step["db_version"].startswith("23.")
        assert refused_step["details"]["created_tables"] == []

        monkeypatch.setattr(SA, "_detect_oracle_version", lambda _ex: "19.23.0.0.0")
        rc_pass = SA.main(argv, skill_dir=SKILL_DIR)
        report_json = (work_dir / "report.json").read_text(encoding="utf-8")
        report_md = (work_dir / "report.md").read_text(encoding="utf-8")
        step = json.loads(report_json)["steps"]["oracle-smoke"]
        assert rc_pass == 0, step
        assert step["status"] == "PASS"
        assert step["details"]["checks"] == {
            "equal": "PASS",
            "changed_value": "PASS",
            "empty_window": "PASS",
        }
        assert step["details"]["failed_drops"] == []
        assert len(step["details"]["created_tables"]) == 3
        assert scratch_password not in report_json and scratch_password not in report_md
        assert cfg.dsn not in report_json and cfg.dsn not in report_md

        with conn.cursor() as cur:
            cur.execute(
                "SELECT table_name FROM all_tables "
                r"WHERE owner = :owner AND table_name LIKE 'C2D\_%' ESCAPE '\'",
                owner=scratch_user.upper(),
            )
            leftover = [str(r[0]) for r in cur.fetchall()]
        assert leftover == []
