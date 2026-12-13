from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

import pytest
from dbt_stand_in import passing_dbt
from signing_helpers import sign_proposal

import odi2dbt.cli as cli
from odi2dbt.cli import main
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.proposal import HierarchyProposal


def _approve_all(prop_dir: Path, ir_dir: Path, *, decide_load: bool = True) -> None:
    for p in sorted(prop_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(p)
        models = []
        for m in prop.models:
            update: dict[str, Any] = {"review_blockers": []}
            if decide_load and m.materialization == "unresolved":
                update["materialization"] = "table"
            models.append(m.model_copy(update=update))
        prop = prop.model_copy(update={"models": models})
        p.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


class _CountingEngine:
    name = "fake-llm"
    damage: ClassVar[str | None] = None
    fix_calls: ClassVar[list[list[ConversionDiagnostic]]] = []

    def __init__(self, **_kwargs: Any) -> None:
        self._det = DeterministicOdiEngine()
        self._props: dict[str, Any] = {}

    def convert(self, m: Any, prop: Any, cfg: Any) -> ConversionResult:
        self._props[m.artifact_id] = prop
        result = self._det.convert(m, prop, cfg)
        is_mart = [Path(f.relative_path).parts[:2] == ("models", "marts") for f in result.files]
        if type(self).damage == "todo":
            for f, mart in zip(result.files, is_mart, strict=True):
                if mart:
                    f.content += "\n-- TODO(odi2dbt): injected blocker\n"
        elif type(self).damage == "drop_mart":
            result.files = [f for f, mart in zip(result.files, is_mart, strict=True) if not mart]
        return result

    def fix(
        self, m: Any, _previous: ConversionResult, errors: list[ConversionDiagnostic], cfg: Any
    ) -> ConversionResult:
        type(self).fix_calls.append(list(errors))
        return self._det.convert(m, self._props[m.artifact_id], cfg)


def _convert_args(paths: dict[str, Path], *extra: str) -> list[str]:
    return [
        "convert", "--proposal", str(paths["prop"]), "--ir-dir", str(paths["ir"]),
        "--dbt-dir", str(paths["dbt"]), "--target-dialect", "duckdb", "--state-db", str(paths["state"]),
        *extra,
    ]  # fmt: skip


def _make_project(
    fixtures: Path,
    tmp_path: Path,
    *,
    blank_target: bool = False,
    hybrid_route: bool = True,
    edit_ir: Callable[[dict[str, Any]], None] | None = None,
    decide_load: bool = True,
) -> dict[str, Path]:
    paths = {
        "ir": tmp_path / "ir",
        "prop": tmp_path / "proposals",
        "dbt": tmp_path / "dbt_proj",
        "state": tmp_path / "state.db",
    }
    xml = fixtures / "odi_single_mapping_join.xml"
    state = ["--state-db", str(paths["state"])]
    assert main(["ingest", "--input", str(xml), "--out-ir", str(paths["ir"]), *state]) == 0
    for ir_file in (paths["ir"] / "mappings").glob("*.json"):
        data = json.loads(ir_file.read_text(encoding="utf-8"))
        if hybrid_route:
            data.setdefault("deploy_props", {})["HYBRID_TRIGGER"] = "<%=odiRef.getOption('MODE')%>"
        for comp in data["components"]:
            if comp["comp_type"] == "JOIN":
                jcond = comp.get("properties", {}).get("JOIN_CONDITION", "")
                if "CONTENT_VERSION" in jcond and "TO_NUMBER(" not in jcond:
                    comp["properties"]["JOIN_CONDITION"] = jcond.replace(
                        "Default.OGG_METADATA.CONTENT_VERSION",
                        "TO_NUMBER(Default.OGG_METADATA.CONTENT_VERSION)",
                    )
                pexpr = comp.get("property_expressions", {}).get("JOIN_CONDITION")
                if pexpr and pexpr.get("parsed") == "@{R0} = @{R1}":
                    pexpr["parsed"] = "@{R0} = TO_NUMBER(@{R1})"
                    pexpr["text"] = comp["properties"]["JOIN_CONDITION"]
            if blank_target and comp["role"] == "TARGET":
                comp["attributes"] = []
        if edit_ir is not None:
            edit_ir(data)
        ir_file.write_text(json.dumps(data), encoding="utf-8")
    propose = ["propose", "--ir-dir", str(paths["ir"]), "--out-proposal", str(paths["prop"])]
    assert main([*propose, "--target-dialect", "duckdb", *state]) == 0
    _approve_all(paths["prop"], paths["ir"], decide_load=decide_load)
    rc = main(_convert_args(paths))
    assert blank_target or rc == (0 if decide_load else 1)
    return paths


@pytest.fixture
def project(
    odi_fixtures_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> dict[str, Path]:
    paths = _make_project(odi_fixtures_dir, tmp_path)
    capsys.readouterr()
    return paths


def _fix_calls_in_hybrid_run(
    paths: dict[str, Path], monkeypatch: pytest.MonkeyPatch, *, damage: str | None = None
) -> list[list[ConversionDiagnostic]]:
    _CountingEngine.fix_calls = []
    _CountingEngine.damage = damage
    monkeypatch.setattr(cli, "HybridLlmEngine", _CountingEngine)
    main(_convert_args(paths, "--mode", "hybrid", "--max-fix-attempts", "2"))
    return _CountingEngine.fix_calls


def test_package_problem_starts_no_fix_attempt(
    project: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (project["dbt"] / "packages.yml").write_text(
        "packages:\n  - git: https://example.invalid/evil.git\n    revision: main\n",
        encoding="utf-8",
    )
    calls = _fix_calls_in_hybrid_run(project, monkeypatch)
    capsys.readouterr()
    assert calls == []


def test_mapping_file_problem_still_starts_a_fix_attempt(
    project: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (project["dbt"] / "packages.yml").write_text(
        "packages:\n  - git: https://example.invalid/evil.git\n    revision: main\n",
        encoding="utf-8",
    )
    calls = _fix_calls_in_hybrid_run(project, monkeypatch, damage="todo")
    capsys.readouterr()
    assert len(calls) == 1
    assert any(d.code == "ODI-VAL-004" for d in calls[0])
    assert not any("packages" in d.message for d in calls[0])


def test_validate_still_reports_the_package_problem(
    project: dict[str, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (project["dbt"] / "packages.yml").write_text(
        "packages:\n  - git: https://example.invalid/evil.git\n    revision: main\n",
        encoding="utf-8",
    )
    _fix_calls_in_hybrid_run(project, monkeypatch)
    (project["dbt"] / "packages.yml").write_text(
        "packages:\n  - git: https://example.invalid/evil.git\n    revision: main\n",
        encoding="utf-8",
    )
    capsys.readouterr()
    rc = main(
        [
            "validate", "--dbt-dir", str(project["dbt"]), "--ir-dir", str(project["ir"]),
            "--target-dialect", "duckdb", "--state-db", str(project["state"]), "--format", "json",
        ]
    )  # fmt: skip
    out = capsys.readouterr().out
    assert rc != 0
    assert "ODI-VAL-007" in out
    assert "packages.yml: packages[0] uses ['git', 'revision']" in out


def test_ir_problem_without_a_file_starts_no_fix_attempt(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, blank_target=True)
    calls = _fix_calls_in_hybrid_run(paths, monkeypatch)
    capsys.readouterr()
    assert calls == []


def test_missing_target_model_still_starts_a_fix_attempt(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path)
    for mart in (paths["dbt"] / "models" / "marts").rglob("*.sql"):
        mart.unlink()
    dbt_calls = passing_dbt(monkeypatch)
    calls = _fix_calls_in_hybrid_run(paths, monkeypatch, damage="drop_mart")
    capsys.readouterr()
    assert len(calls) == 1
    assert any(d.fixable_by_regeneration and d.target_path is None for d in calls[0])
    assert [c for c, _ in dbt_calls] == ["compile"]
