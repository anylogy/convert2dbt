from __future__ import annotations

import io
import json
from collections.abc import Mapping
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main

_RUNTIME_DIRS = frozenset({".inf2dbt", "dbt_packages", "logs", "target"})


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    with redirect_stdout(out), redirect_stderr(io.StringIO()):
        rc = main(argv)
    raw = out.getvalue().strip()
    return rc, json.loads(raw) if raw else {}


def convert_exports(
    exports: Mapping[str, str], work_dir: Path, *, target_dialect: str = "duckdb"
) -> tuple[Path, dict[str, Any]]:
    work_dir.mkdir(parents=True, exist_ok=True)
    xml_paths = []
    for name, text in exports.items():
        path = work_dir / name
        path.write_text(text, encoding="utf-8")
        xml_paths.append(str(path))
    ir_dir = work_dir / "ir"
    prop_dir = work_dir / "proposals"
    dbt_dir = work_dir / f"dbt_{target_dialect}"
    state = ["--state-db", str(work_dir / "state.db"), "--format", "json"]

    rc, out = _run_cli_json(["ingest", "--input", *xml_paths, "--out-ir", str(ir_dir), *state])
    assert rc == 0, out
    rc, out = _run_cli_json(
        ["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), *state]
    )
    assert rc == 0, out
    for prop_file in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(prop_file)
    rc, conv = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--schema-freeze",
            "true",
            *state,
        ]
    )
    assert rc == 0, conv
    return dbt_dir, conv


def _generated_files(dbt_dir: Path) -> list[str]:
    return sorted(
        path.relative_to(dbt_dir).as_posix()
        for path in dbt_dir.rglob("*")
        if path.is_file() and not _RUNTIME_DIRS & set(path.relative_to(dbt_dir).parts)
    )


def _merged_yaml(rel: str) -> bool:
    name = rel.rsplit("/", 1)[-1]
    return rel == "selectors.yml" or (name.startswith("_") and name.endswith("__sources.yml"))


def _assert_yaml_contains(single: Any, combined: Any, where: str) -> None:
    if isinstance(single, dict):
        assert isinstance(combined, dict), where
        assert set(single) == set(combined), f"{where}: keys {set(single)} != {set(combined)}"
        for key, value in single.items():
            _assert_yaml_contains(value, combined[key], f"{where}.{key}")
    elif isinstance(single, list):
        assert isinstance(combined, list), where
        for item in single:
            if isinstance(item, dict) and "name" in item:
                same = [
                    c for c in combined if isinstance(c, dict) and c.get("name") == item["name"]
                ]
                assert len(same) == 1, f"{where}: {len(same)} entries named {item['name']!r}"
                _assert_yaml_contains(item, same[0], f"{where}[{item['name']}]")
            else:
                assert item in combined, f"{where}: {item!r} missing"
    else:
        assert single == combined, f"{where}: {single!r} != {combined!r}"


def assert_project_contains(single_dir: Path, combined_dir: Path) -> None:
    files = _generated_files(single_dir)
    assert any(f.endswith(".sql") for f in files), f"no generated SQL in {single_dir}"
    for rel in files:
        combined = combined_dir / rel
        assert combined.is_file(), f"{rel} is missing from the combined project"
        single_bytes = (single_dir / rel).read_bytes()
        if single_bytes == combined.read_bytes():
            continue
        assert _merged_yaml(rel), f"{rel} differs in the combined project"
        _assert_yaml_contains(
            yaml.safe_load(single_bytes), yaml.safe_load(combined.read_bytes()), rel
        )
