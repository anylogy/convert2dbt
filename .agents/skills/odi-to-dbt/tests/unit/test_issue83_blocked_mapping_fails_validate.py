from __future__ import annotations

import json
from pathlib import Path
from typing import Any, ClassVar

import pytest
import yaml
from dbt_stand_in import passing_dbt, replayed_dbt
from signing_helpers import cli_approve
from test_fix_loop_scope import _convert_args, _make_project
from test_issue42_blocked_dag import _clean_mapping, _run_convert, _write_ir_and_approve

import odi2dbt.cli as odi_cli
from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

TARGET = "OGG_DEPLOYMENT_PROFILE"
MART_REL = Path("models/marts/copy_of_first_folder/ogg_deployment_profile.sql")


def _cli(capsys: pytest.CaptureFixture[str], argv: list[str]) -> tuple[int, dict[str, Any]]:
    capsys.readouterr()
    rc = main([*argv, "--format", "json"])
    out = capsys.readouterr().out.strip()
    return rc, json.loads(out) if out else {}


def _pipeline(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    xml: Path,
    dialect: str,
    *,
    overrides: dict[str, Any] | None = None,
    airflow_dags_dir: Path | None = None,
) -> dict[str, Any]:
    ir_dir, prop_dir, dbt_dir = tmp_path / "ir", tmp_path / "proposals", tmp_path / "dbt"
    db = tmp_path / "state.db"
    ov_args: list[str] = []
    if overrides is not None:
        ov_file = tmp_path / "overrides.yml"
        ov_file.write_text(yaml.safe_dump(overrides), encoding="utf-8")
        ov_args = ["--overrides", str(ov_file)]
    dags_args = ["--airflow-dags-dir", str(airflow_dags_dir)] if airflow_dags_dir else []
    common = ["--state-db", str(db)]
    assert _cli(capsys, ["ingest", "--input", str(xml), "--out-ir", str(ir_dir), *common])[0] == 0
    rc, _ = _cli(
        capsys,
        [
            "propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir),
            "--target-dialect", dialect, *ov_args, *common,
        ],
    )
    assert rc == 0
    capsys.readouterr()
    rc = cli_approve(
        main,
        ["approve", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), *ov_args, *common],
    )
    capsys.readouterr()
    assert rc == 0
    conv_rc, conv = _cli(
        capsys,
        [
            "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), "--dbt-dir",
            str(dbt_dir), *dags_args, "--target-dialect", dialect, "--packages-mode", "local",
            *ov_args, *common,
        ],
    )
    (prop_file,) = sorted(prop_dir.glob("*.yml"))
    return {
        "ir": ir_dir,
        "dbt": dbt_dir,
        "db": db,
        "ov_args": ov_args,
        "proposal": HierarchyProposal.from_yaml(prop_file),
        "convert_rc": conv_rc,
        "convert": conv,
    }


def _validate(
    capsys: pytest.CaptureFixture[str],
    run: dict[str, Any],
    dialect: str,
    *extra: str,
) -> tuple[int, dict[str, Any]]:
    return _cli(
        capsys,
        [
            "validate", "--dbt-dir", str(run["dbt"]), "--ir-dir", str(run["ir"]),
            "--target-dialect", dialect, "--offline-stubs", "--dbt-compile",
            *run["ov_args"], "--state-db", str(run["db"]), *extra,
        ],
    )


def _mart(run: dict[str, Any]) -> Any:
    return next(m for m in run["proposal"].models if m.layer == "marts")


_BLOCKED_CASES = [
    ("odi_pkg_single_mapping.xml", "duckdb"),
    ("odi_pkg_single_mapping.xml", "oracle"),
    ("odi_single_mapping_join.xml", "oracle"),
]


@pytest.mark.parametrize(("fixture", "dialect"), _BLOCKED_CASES)
def test_gen011_blocked_fixture_fails_validate_without_override(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fixture: str,
    dialect: str,
) -> None:
    dbt_runs = replayed_dbt(monkeypatch, replay=False)
    run = _pipeline(tmp_path, capsys, odi_fixtures_dir / fixture, dialect)

    mart = _mart(run)
    assert mart.materialization == "unresolved"
    assert any("materialization_overrides" in b for b in mart.review_blockers)
    assert "## Open Decisions" in run["proposal"].to_markdown_tree()

    assert run["convert_rc"] == 1
    (conv,) = run["convert"]["conversions"]
    assert conv["status"] == "PARTIAL"
    errors = {d["code"] for d in run["convert"]["diagnostics"] if d["severity"] == "ERROR"}
    assert errors == {"ODI-GEN-011"}

    mart_sql = (run["dbt"] / MART_REL).read_text(encoding="utf-8")
    assert "TODO(odi2dbt): ODI-GEN-011" in mart_sql
    assert 'materialized="table"' not in mart_sql
    assert "where null /* TODO(odi2dbt): ODI-GEN-011" in mart_sql

    rc, val = _validate(capsys, run, dialect)
    assert rc == 1
    assert val["overall"] == "FAIL"
    assert val["static_status"] == "FAIL"
    assert val["dbt_parse_status"] == "PASS"
    assert val["dbt_compile_status"] == "PASS"
    todo_diags = [d for d in val["diagnostics"] if d["code"] == "ODI-VAL-004"]
    assert len(todo_diags) == 1
    assert todo_diags[0]["target_path"].endswith(MART_REL.as_posix())
    assert "ODI-GEN-011" in todo_diags[0]["message"]
    assert "materialization_overrides" in todo_diags[0]["message"]
    dag_diags = [d for d in val["diagnostics"] if d["code"] == "ODI-VAL-008"]
    assert len(dag_diags) == 1
    assert "fail-closed" in dag_diags[0]["message"]
    assert "ODI-GEN-011" in dag_diags[0]["message"]
    assert dbt_runs == ["real", "real"]


@pytest.mark.parametrize(("fixture", "dialect"), _BLOCKED_CASES[1:])
def test_gen011_blocked_fixture_passes_validate_with_override(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fixture: str,
    dialect: str,
) -> None:
    dbt_runs = replayed_dbt(monkeypatch, replay=False)
    run = _pipeline(
        tmp_path,
        capsys,
        odi_fixtures_dir / fixture,
        dialect,
        overrides={"materialization_overrides": {TARGET: "table"}},
    )
    mart = _mart(run)
    assert (mart.materialization, mart.review_blockers) == ("table", [])
    assert run["convert_rc"] == 0, run["convert"]["diagnostics"]
    assert run["convert"]["conversions"][0]["status"] == "CONVERTED"
    mart_sql = (run["dbt"] / MART_REL).read_text(encoding="utf-8")
    assert "config(materialized='table')" in mart_sql
    assert "TODO(odi2dbt)" not in mart_sql

    rc, val = _validate(capsys, run, dialect)
    assert rc == 0, val["diagnostics"]
    assert val["overall"] == "PASS"
    assert val["dbt_compile_status"] == "PASS"
    assert val["dag_files_checked"] == 2
    assert dbt_runs == ["real", "real"]


def test_validate_checks_dags_in_airflow_dags_dir(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    replayed_dbt(monkeypatch)
    dags_dir = tmp_path / "airflow_dags"
    run = _pipeline(
        tmp_path,
        capsys,
        odi_fixtures_dir / "odi_pkg_single_mapping.xml",
        "oracle",
        airflow_dags_dir=dags_dir,
    )
    assert run["convert_rc"] == 1
    assert not (run["dbt"] / "airflow").exists()
    (dag_file,) = sorted(dags_dir.rglob("dag_*.py"))

    rc, val = _validate(capsys, run, "oracle")
    assert rc == 1
    assert val["dag_files_checked"] == 0
    assert not any(d["code"] == "ODI-VAL-008" for d in val["diagnostics"])

    rc, val = _validate(capsys, run, "oracle", "--airflow-dags-dir", str(dags_dir))
    assert rc == 1
    assert val["dag_files_checked"] == 2
    (dag_diag,) = [d for d in val["diagnostics"] if d["code"] == "ODI-VAL-008"]
    assert dag_diag["target_path"] == str(dag_file)

    (dags_dir / "broken.py").write_text("def broken(:\n", encoding="utf-8")
    rc, val = _validate(capsys, run, "oracle", "--airflow-dags-dir", str(dags_dir))
    assert rc == 1
    assert val["dag_files_checked"] == 3
    assert any(
        d["code"] == "ODI-VAL-003" and d["target_path"].endswith("broken.py")
        for d in val["diagnostics"]
    )


def test_validate_checks_content_hashes_in_airflow_dags_dir(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    replayed_dbt(monkeypatch)
    dags_dir = tmp_path / "airflow_dags"
    run = _pipeline(
        tmp_path,
        capsys,
        odi_fixtures_dir / "odi_pkg_single_mapping.xml",
        "oracle",
        airflow_dags_dir=dags_dir,
    )
    staging_dag = dags_dir / "shared_staging_dag.py"
    assert "# Content-SHA256: " in staging_dag.read_text(encoding="utf-8")
    rc, val = _validate(capsys, run, "oracle", "--airflow-dags-dir", str(dags_dir))
    assert not any(d["code"] == "ODI-VAL-009" for d in val["diagnostics"])

    staging_dag.write_text(
        staging_dag.read_text(encoding="utf-8").replace('"run", "--select"', '"run", "--exclude"'),
        encoding="utf-8",
    )
    rc, val = _validate(capsys, run, "oracle", "--airflow-dags-dir", str(dags_dir))
    assert rc == 1
    (diag,) = [d for d in val["diagnostics"] if d["code"] == "ODI-VAL-009"]
    assert diag["target_path"].endswith("shared_staging_dag.py")


def test_validate_rejects_missing_airflow_dags_dir(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "dbt").mkdir()
    with pytest.raises(FileNotFoundError, match="Airflow DAG directory not found"):
        main(
            [
                "validate", "--dbt-dir", str(tmp_path / "dbt"), "--airflow-dags-dir",
                str(tmp_path / "missing"), "--target-dialect", "oracle",
                "--state-db", str(tmp_path / "state.db"),
            ]
        )


def test_cli_level_error_with_clean_models_fails_validate_through_dag_gate(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_eu = _clean_mapping("MAP_EU", target_table="DIM_EU", resolved_vars={"#PRJ.REGION": "EU"})
    m_us = _clean_mapping("MAP_US", target_table="DIM_US", resolved_vars={"#PRJ.REGION": "US"})
    paths = _write_ir_and_approve(tmp_path, [m_eu, m_us])
    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "ODI-GEN-012" for d in payload["diagnostics"])

    rc, val = _cli(
        capsys,
        [
            "validate", "--dbt-dir", str(paths["dbt"]), "--ir-dir", str(paths["ir"]),
            "--target-dialect", "duckdb", "--offline-stubs", "--state-db", str(paths["state"]),
        ],
    )
    assert rc == 1
    assert not any(d["code"] == "ODI-VAL-004" for d in val["diagnostics"])
    gated = sorted(
        Path(d["target_path"]).name for d in val["diagnostics"] if d["code"] == "ODI-VAL-008"
    )
    assert gated == ["dag_map_eu.py", "dag_map_us.py"]


def test_dag_gate_flags_runnable_dag_of_blocked_mapping(tmp_path: Path) -> None:
    from odi2dbt.validate.dag_gate import check_dag_guards, inspect_dags, provenance_unit

    m = _clean_mapping("MAP_CUST")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    clean = build_cosmos_dag_file(m, prop, conversion_status="CONVERTED", diagnostics=[])
    err = ConversionDiagnostic.from_code(
        "ODI-GEN-011", source_artifact=m.artifact_id, message="Missing IKM strategy"
    )
    guarded = build_cosmos_dag_file(m, prop, conversion_status="PARTIAL", diagnostics=[err])
    clean_path = tmp_path / "clean.py"
    guarded_path = tmp_path / "guarded.py"
    clean_path.write_text(clean.content, encoding="utf-8")
    guarded_path.write_text(guarded.content, encoding="utf-8")

    dags, parse_diags = inspect_dags([(clean_path, "clean.py"), (guarded_path, "guarded.py")])
    assert parse_diags == []
    assert [d.has_guard for d in dags] == [False, True]
    assert "ODI-GEN-011" in (dags[1].guard_message or "")
    unit = provenance_unit(clean.content)
    assert unit == ("dw", "map_cust")

    assert check_dag_guards(dags[:1], {}) == []
    (diag,) = check_dag_guards(dags[:1], {unit: ["models/marts/dw/dim_map_cust.sql"]})
    assert diag.code == "ODI-VAL-008"
    assert "no fail-closed guard" in diag.message
    (diag,) = check_dag_guards(dags, {unit: ["models/marts/dw/dim_map_cust.sql"]})
    assert "is fail-closed" in diag.message and Path(diag.target_path or "").name == "guarded.py"


def test_dag_gate_pairs_model_and_dag_headers_of_a_name_with_jinja(tmp_path: Path) -> None:
    from odi2dbt.convert.deterministic import _provenance_sql_header
    from odi2dbt.validate.dag_gate import check_dag_guards, inspect_dags, provenance_unit

    m = _clean_mapping("MAP_CUST", folder="DW {{ x }}")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    dag = build_cosmos_dag_file(m, prop, conversion_status="CONVERTED", diagnostics=[])
    model_header = _provenance_sql_header(m)
    assert "{% raw %}" in model_header and "{% raw %}" not in dag.content
    unit = provenance_unit(model_header)
    assert unit == provenance_unit(dag.content) == ("dw {{ x }}", "map_cust")

    dag_path = tmp_path / "dag.py"
    dag_path.write_text(dag.content, encoding="utf-8")
    dags, parse_diags = inspect_dags([(dag_path, "dag.py")])
    assert parse_diags == [] and not dags[0].has_guard
    (diag,) = check_dag_guards(dags, {unit: ["models/marts/dw/dim_map_cust.sql"]})
    assert diag.code == "ODI-VAL-008"
    assert "no fail-closed guard" in diag.message

def _header(mapping: str = "MAP_X") -> str:
    return (
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder=DW | package=- | mapping={mapping} | SHA256: {'a' * 64}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
    )


def test_add_blocking_markers_marks_every_unmarked_error() -> None:
    from odi2dbt.convert.blocking import add_blocking_markers, todo_codes

    m = _clean_mapping("MAP_X", target_table="DIM_X")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    mart_rel = next(pm.relative_path for pm in prop.models if pm.layer == "marts")
    stg_rel = next(pm.relative_path for pm in prop.models if pm.layer == "staging")
    files = [
        GeneratedFile(Path(stg_rel), _header() + "select 1 as id", "sql_model"),
        GeneratedFile(Path(mart_rel), _header() + "{{ config(materialized='table') }}\nselect 1", "sql_model"),
        GeneratedFile(Path("models/marts/dw/_models.yml"), "version: 2\n", "schema_yml"),
    ]

    warn = ConversionDiagnostic.from_code("ODI-GEN-009", source_artifact=m.artifact_id, message="w")
    val = ConversionDiagnostic.from_code("ODI-VAL-001", source_artifact=m.artifact_id, message="v")
    assert add_blocking_markers(files, [warn, val], prop) == files

    errs = [
        ConversionDiagnostic.from_code(
            "ODI-GEN-007", source_artifact=m.artifact_id, component_name="DIM_X.ID", message="check"
        ),
        ConversionDiagnostic.from_code(
            "ODI-GEN-006", source_artifact=m.artifact_id, component_name="SRC_A", message="cdc\n*/ x"
        ),
    ]
    out = add_blocking_markers(files, errs, prop)
    by_rel = {f.relative_path.as_posix(): f.content for f in out}
    mart = by_rel[mart_rel]
    assert todo_codes(mart) == {"ODI-GEN-007", "ODI-GEN-006"}
    lines = mart.split("\n")
    assert lines[2].startswith("-- Content-SHA256:")
    assert lines[3].startswith("-- TODO(odi2dbt): ODI-GEN-007 DIM_X.ID:")
    assert lines[4].startswith("-- TODO(odi2dbt): ODI-GEN-006 SRC_A:")
    assert "cdc" not in lines[4] and "*/" not in lines[4]
    assert by_rel[stg_rel] == files[0].content
    assert by_rel["models/marts/dw/_models.yml"] == files[2].content
    assert add_blocking_markers(out, errs, prop) == out

    marked_stg = [
        GeneratedFile(files[0].relative_path, files[0].content + "\n-- TODO(odi2dbt): ODI-GEN-006 x", "sql_model"),
        files[1],
    ]
    out = add_blocking_markers(marked_stg, errs, prop)
    assert todo_codes(out[1].content) == {"ODI-GEN-007"}


def test_only_sql_todo_markers_count_as_llm_fixable() -> None:
    from odi2dbt.convert.llm_engine import has_llm_fixable_todo

    assert not has_llm_fixable_todo("select 1")
    assert has_llm_fixable_todo("-- TODO(odi2dbt): injected blocker")
    assert has_llm_fixable_todo("null /* TODO(odi2dbt): ODI-PRS-002 X: decode */")
    assert not has_llm_fixable_todo("where null /* TODO(odi2dbt): ODI-GEN-011 T: load */ is not null")
    assert has_llm_fixable_todo(
        "-- TODO(odi2dbt): ODI-GEN-011 T: load\nnull /* TODO(odi2dbt): ODI-GEN-007 X: type */"
    )


class _MarkerRemovingEngine:
    name = "fake-llm"
    fix_calls: ClassVar[list[list[ConversionDiagnostic]]] = []

    def __init__(self, **_kwargs: Any) -> None:
        from odi2dbt.convert.deterministic import DeterministicOdiEngine

        self._det = DeterministicOdiEngine()

    def convert(self, m: Any, prop: Any, cfg: Any) -> Any:
        result = self._det.convert(m, prop, cfg)
        for f in result.files:
            f.content = f.content.replace("TODO(odi2dbt)", "LLM-rewritten")
        return result

    def fix(self, m: Any, previous: Any, errors: list[ConversionDiagnostic], cfg: Any) -> Any:
        type(self).fix_calls.append(list(errors))
        return previous


def test_hybrid_run_keeps_the_marker_and_never_asks_the_llm_to_decide_the_load(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, decide_load=False)
    capsys.readouterr()
    dbt_calls = passing_dbt(monkeypatch)
    _MarkerRemovingEngine.fix_calls = []
    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _MarkerRemovingEngine)
    rc = main(_convert_args(paths, "--mode", "hybrid", "--max-fix-attempts", "2"))
    capsys.readouterr()
    assert rc == 1
    mart_sql = (paths["dbt"] / MART_REL).read_text(encoding="utf-8")
    assert "TODO(odi2dbt): ODI-GEN-011" in mart_sql
    assert _MarkerRemovingEngine.fix_calls == []
    assert [c for c, _ in dbt_calls] == ["compile"]
