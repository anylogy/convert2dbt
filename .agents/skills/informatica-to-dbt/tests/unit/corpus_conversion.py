from __future__ import annotations

import io
import json
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import approve_proposal_file, enable_test_trust

from inf2dbt.cli import main
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import has_todo_marker

DIALECTS: tuple[str, ...] = ("duckdb", "oracle")


@dataclass(frozen=True)
class EngineResult:
    fixture: str
    dialect: str
    artifact_id: str
    status: str
    todo_files: tuple[str, ...]
    diagnostics: tuple[tuple[str, str, str], ...]


@dataclass
class FixtureRun:
    xml_path: Path
    work_dir: Path
    ingest_rc: int
    ingest: dict[str, Any]
    offload_tasks: list[str] = field(default_factory=list)
    has_proposals: bool = False
    convert: dict[str, tuple[int, dict[str, Any]]] = field(default_factory=dict)

    def dbt_dir(self, dialect: str) -> Path:
        return self.work_dir / f"dbt_{dialect}"


@dataclass
class CorpusConversion:
    root: Path
    fixtures: dict[str, FixtureRun]
    engine_results: list[EngineResult]


def corpus_xml_files(fixtures_dir: Path) -> list[Path]:
    xml_files = sorted(
        (p for p in fixtures_dir.iterdir() if p.is_file() and p.suffix.lower() == ".xml"),
        key=lambda p: p.name,
    )
    assert xml_files, f"No XML fixtures found under {fixtures_dir}"
    return xml_files


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    if not raw:
        return rc, {}
    return rc, json.loads(raw)


def _approve_proposals(prop_dir: Path) -> list[str]:
    offload_tasks: list[str] = []
    for prop_file in sorted(prop_dir.glob("*.yml")):
        sealed = approve_proposal_file(prop_file)
        folder = sealed.folder_name or ""
        for task in sealed.offload_tasks:
            offload_tasks.append(f"{folder}/{task}" if folder else str(task))
    return sorted(set(offload_tasks))


def _convert_fixture(xml_path: Path, work_dir: Path) -> FixtureRun:
    ir_dir = work_dir / "ir"
    prop_dir = work_dir / "proposals"
    ingest_db = work_dir / "ingest.db"

    rc_ingest, ing = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(ingest_db),
            "--format",
            "json",
        ]
    )
    run = FixtureRun(xml_path=xml_path, work_dir=work_dir, ingest_rc=rc_ingest, ingest=ing)
    if rc_ingest != 0 or int(ing.get("mappings_count", 0)) == 0:
        return run

    rc_propose, _ = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(ingest_db),
            "--format",
            "json",
        ]
    )
    assert rc_propose == 0, f"propose failed for {xml_path.name} (rc={rc_propose})"
    run.offload_tasks = _approve_proposals(prop_dir)
    run.has_proposals = any(prop_dir.glob("*.yml"))
    if not run.has_proposals:
        return run

    for dialect in DIALECTS:
        run.convert[dialect] = _run_cli_json(
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                dialect,
                "--dbt-dir",
                str(run.dbt_dir(dialect)),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                "--state-db",
                str(work_dir / f"convert_{dialect}.db"),
                "--format",
                "json",
            ]
        )
    return run


def convert_corpus(fixtures_dir: Path, root: Path) -> CorpusConversion:
    engine_results: list[EngineResult] = []
    current: dict[str, str] = {}
    real_convert: Callable[..., Any] = DeterministicConversionEngine.convert

    def recording_convert(
        self: DeterministicConversionEngine, mapping: Any, proposal: Any, dialect: str, config: Any
    ) -> Any:
        res = real_convert(self, mapping, proposal, dialect, config)
        engine_results.append(
            EngineResult(
                fixture=current["fixture"],
                dialect=dialect,
                artifact_id=str(mapping.artifact_id),
                status=str(res.status),
                todo_files=tuple(
                    str(ef.relative_path) for ef in res.files if has_todo_marker(ef.content)
                ),
                diagnostics=tuple(
                    (d.code, d.severity.value, d.message) for d in res.diagnostics
                ),
            )
        )
        return res

    fixtures: dict[str, FixtureRun] = {}
    with pytest.MonkeyPatch.context() as mp:
        enable_test_trust(mp)
        mp.setattr(DeterministicConversionEngine, "convert", recording_convert)
        for idx, xml_path in enumerate(corpus_xml_files(fixtures_dir)):
            current["fixture"] = xml_path.name
            fixtures[xml_path.name] = _convert_fixture(xml_path, root / f"fixture_{idx}")
    return CorpusConversion(root=root, fixtures=fixtures, engine_results=engine_results)
