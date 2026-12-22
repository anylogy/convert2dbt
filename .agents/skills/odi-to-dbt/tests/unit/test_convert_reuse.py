"""convert reuses the result of an unchanged mapping and converts everything else again."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import cli_approve

from odi2dbt.cli import main
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.core import result_store


class Workspace:
    def __init__(self, root: Path, exports: list[Path], capsys: pytest.CaptureFixture[str]) -> None:
        self.root, self.capsys = root, capsys
        self.ir, self.proposals, self.dbt = root / "ir", root / "proposals", root / "dbt"
        self.db = ["--state-db", str(root / "state.db")]
        inputs = [str(p) for p in exports]
        assert main(["ingest", "--input", *inputs, "--out-ir", str(self.ir), *self.db]) == 0
        self.propose("duckdb")

    def propose(self, dialect: str) -> None:
        argv = ["propose", "--ir-dir", str(self.ir), "--out-proposal", str(self.proposals)]
        assert main([*argv, "--target-dialect", dialect, "--force", *self.db]) == 0
        self.approve()

    def approve(self, *extra: str, proposal: Path | None = None) -> None:
        target = str(proposal or self.proposals)
        argv = ["approve", "--proposal", target, "--ir-dir", str(self.ir)]
        assert cli_approve(main, [*argv, "--status", "APPROVED", *self.db, *extra]) == 0

    def convert(self, *extra: str, dbt: Path | None = None) -> tuple[int, dict[str, Any]]:
        self.capsys.readouterr()
        argv = ["convert", "--proposal", str(self.proposals), "--ir-dir", str(self.ir)]
        argv += ["--dbt-dir", str(dbt or self.dbt), "--format", "json", "--jobs", "1", *self.db]
        if "--target-dialect" not in extra:
            argv += ["--target-dialect", "duckdb"]
        rc = main([*argv, *extra])
        return rc, json.loads(self.capsys.readouterr().out)

    def files(self, dbt: Path | None = None) -> dict[str, bytes]:
        root = dbt or self.dbt
        found = (p for p in root.rglob("*") if p.is_file() and STATE not in p.parts)
        return {str(p.relative_to(root)): p.read_bytes() for p in found}

    def remove_files(self) -> None:
        """Remove the generated files; keep the stored results."""
        shutil.move(self.dbt / STATE, self.root / "kept")
        shutil.rmtree(self.dbt)
        self.dbt.mkdir()
        shutil.move(self.root / "kept", self.dbt / STATE)

    def assert_same_as_fresh(self, *extra: str) -> None:
        """The stored results give the same files as a conversion into an empty folder."""
        self.remove_files()
        assert self.convert(*extra)[1]["mappings_reused"] == 2
        fresh = self.root / "fresh"
        self.convert("--no-reuse-results", *extra, dbt=fresh)
        assert self.files() == self.files(fresh)
        assert not (fresh / STATE / "results").exists()


STATE = ".odi2dbt"


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    seen: list[str] = []
    real = DeterministicOdiEngine.convert

    def _convert(self: Any, mapping: Any, *args: Any, **kwargs: Any) -> Any:
        seen.append(mapping.artifact_id)
        return real(self, mapping, *args, **kwargs)

    monkeypatch.setattr(DeterministicOdiEngine, "convert", _convert)
    return seen


@pytest.fixture
def ws(
    odi_fixtures_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], calls: list[str]
) -> Workspace:
    """Two converted mappings, with their results stored."""
    ws = Workspace(tmp_path, [odi_fixtures_dir / name for name in EXPORTS], capsys)
    _rc, out = ws.convert()
    assert len(calls) == 2 and out["mappings_reused"] == 0
    calls.clear()
    return ws


EXPORTS = ["odi_single_mapping_join.xml", "odi_pkg_single_mapping.xml"]


def test_unchanged_mappings_are_reused_with_the_same_files(ws: Workspace, calls: list[str]) -> None:
    before = ws.files()
    ws.remove_files()
    _rc, out = ws.convert()
    assert calls == [] and out["mappings_reused"] == 2
    assert ws.files() == before


def test_only_the_changed_mapping_is_converted_again(ws: Workspace, calls: list[str]) -> None:
    proposal = sorted(ws.proposals.glob("*.yml"))[-1]
    text = proposal.read_text(encoding="utf-8")
    for path in (ws.ir / "mappings").glob("*.json"):
        ir = json.loads(path.read_text(encoding="utf-8"))
        if ir["mapping_name"] in text:
            path.write_text(json.dumps({**ir, "description": "changed"}), encoding="utf-8")
            break
    ws.approve(proposal=proposal)
    _rc, out = ws.convert()
    assert len(calls) == 1 and ir["mapping_name"] in calls[0]
    assert out["mappings_reused"] == 1
    ws.assert_same_as_fresh()


def test_changed_configuration_converts_again(ws: Workspace, calls: list[str]) -> None:
    overrides = ws.root / "overrides.yml"
    overrides.write_text("run_id_var: etl_run_id\n", encoding="utf-8")
    ws.approve("--overrides", str(overrides))
    ws.convert("--overrides", str(overrides))
    assert len(calls) == 2
    ws.assert_same_as_fresh("--overrides", str(overrides))


def test_other_dialect_converts_again(ws: Workspace, calls: list[str]) -> None:
    shutil.rmtree(ws.proposals)
    ws.propose("postgres")
    ws.convert("--target-dialect", "postgres", "--force")
    assert len(calls) == 2
    ws.assert_same_as_fresh("--target-dialect", "postgres")


@pytest.mark.parametrize("fingerprint", ["another tool version", ""])
def test_changed_or_unknown_tool_converts_again(
    ws: Workspace, calls: list[str], monkeypatch: pytest.MonkeyPatch, fingerprint: str
) -> None:
    monkeypatch.setattr(result_store, "tool_fingerprint", lambda _folders: fingerprint)
    _rc, out = ws.convert()
    assert len(calls) == 2 and out["mappings_reused"] == 0


def test_damaged_result_is_converted_again(ws: Workspace, calls: list[str]) -> None:
    sorted((ws.dbt / STATE / "results").glob("*.json"))[0].write_text("{", encoding="utf-8")
    _rc, out = ws.convert()
    assert len(calls) == 1 and out["mappings_reused"] == 1
    ws.assert_same_as_fresh()


def test_failed_mapping_is_not_stored(
    ws: Workspace, calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    shutil.rmtree(ws.dbt / STATE / "results")

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("boom")

    with monkeypatch.context() as patch:
        patch.setattr(DeterministicOdiEngine, "convert", _boom)
        assert ws.convert()[0] == 1
    _rc, out = ws.convert()
    assert len(calls) == 2 and out["mappings_reused"] == 0
