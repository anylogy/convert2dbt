from __future__ import annotations

import io
import json
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.validate.dbt_validator import find_dbt_executable, subprocess_env


def run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


@dataclass
class PipelineRun:
    convert_rc: int
    convert: dict[str, Any]
    dbt_dir: Path
    ir_dir: Path

    def diagnostics(self, *, code: str | None = None, severity: str | None = None) -> list[dict]:
        return [
            d
            for d in self.convert.get("diagnostics", [])
            if (code is None or d["code"] == code)
            and (severity is None or d["severity"] == severity)
        ]

    def status(self, mapping_name: str | None = None) -> str:
        rows = self.convert.get("conversions", [])
        if mapping_name is not None:
            rows = [r for r in rows if r["artifact_id"].split("/")[-1].startswith(mapping_name)]
        assert len(rows) == 1, rows
        return str(rows[0]["status"])

    def model_sql(self, relative: str) -> str:
        return (self.dbt_dir / relative).read_text(encoding="utf-8")


def run_cli_pipeline(
    xml_path: Path,
    work_dir: Path,
    *,
    dialect: str = "duckdb",
    params: Path | None = None,
) -> PipelineRun:
    ir_dir = work_dir / "ir"
    prop_dir = work_dir / "proposals"
    dbt_dir = work_dir / f"dbt_{dialect}"
    state_db = work_dir / "state.db"
    ingest_argv = ["ingest", "--input", str(xml_path), "--out-ir", str(ir_dir)]
    if params is not None:
        ingest_argv += ["--params", str(params)]
    rc_ing, ing = run_cli_json([*ingest_argv, "--state-db", str(state_db), "--format", "json"])
    assert rc_ing == 0, ing
    rc_prop, prop = run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0, prop
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf, ir_dir=ir_dir)
    rc_conv, conv = run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            dialect,
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--schema-freeze",
            "true",
            "--packages-mode",
            "local",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    return PipelineRun(convert_rc=rc_conv, convert=conv, dbt_dir=dbt_dir, ir_dir=ir_dir)


class DbtDuckdbProject:
    def __init__(self, dbt_dir: Path, duckdb_path: Path, profiles_dir: Path) -> None:
        exe = find_dbt_executable(None)
        assert exe is not None, "dbt-core v1 executable must be installed (no skips allowed)"
        self.exe = exe
        self.dbt_dir = dbt_dir
        self.duckdb_path = duckdb_path
        self.profiles_dir = profiles_dir
        profiles_dir.mkdir(parents=True, exist_ok=True)
        proj = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
        (profiles_dir / "profiles.yml").write_text(
            yaml.safe_dump(
                {
                    proj["profile"]: {
                        "target": "dev",
                        "outputs": {
                            "dev": {
                                "type": "duckdb",
                                "path": str(duckdb_path),
                                "schema": "dbt_target",
                                "threads": 1,
                            }
                        },
                    }
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        self._dbt("deps")

    def _dbt(self, *args: str) -> str:
        proc = subprocess.run(
            [
                self.exe,
                *args,
                "--project-dir",
                str(self.dbt_dir),
                "--profiles-dir",
                str(self.profiles_dir),
            ],
            env=subprocess_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"dbt {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}"
        return proc.stdout

    def run(self, select: str | None = None) -> str:
        return self._dbt("run", *(["--select", select] if select else []))
