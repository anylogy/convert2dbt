from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
import sqlglot
import toon_format
import yaml
from signing_helpers import sign_proposal

from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "odi"


def _strip_dbt_jinja(sql: str) -> str:
    s = re.sub(r"\{\{\s*config\s*\(.*?\)\s*\}\}", "", sql, flags=re.DOTALL)
    s = re.sub(r"\{\{\s*source\s*\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", r"\1.\2", s)
    s = re.sub(r"\{\{\s*ref\s*\(\s*'([^']+)'\s*\)\s*\}\}", r"\1", s)
    s = re.sub(r"\{\{\s*var\s*\(\s*'([^']+)'\s*\)\s*\}\}", r"'\1'", s)
    return s.strip()


def _approve_all(prop_dir: Path, ir_dir: Path, *, clear_blockers: bool = True) -> None:
    for p in sorted(prop_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(p)
        if clear_blockers:
            prop = prop.model_copy(
                update={"models": [m.model_copy(update={"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}) for m in prop.models]}
            )
        p.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


def _cli(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, dict]:
    rc = main([*argv, "--format", "toon"])
    return rc, toon_format.decode(capsys.readouterr().out)


def _convert_args(prop: Path, ir_dir: Path, dbt_dir: Path, state_db: Path) -> list[str]:
    return [
        "convert", "--proposal", str(prop), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb",
        "--dbt-dir", str(dbt_dir), "--mode", "deterministic", "--schema-freeze", "true",
        "--state-db", str(state_db),
    ]


def test_phase2_end_to_end_cli_on_single_mapping_and_package_fixtures(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    common = ["--state-db", str(state_db)]

    rc, _ = _cli(
        [
            "ingest", "--input", str(ODI_FIXTURES / "odi_single_mapping_join.xml"),
            str(ODI_FIXTURES / "odi_pkg_single_mapping.xml"), "--out-ir", str(ir_dir), *common,
        ],
        capsys,
    )
    assert rc == 0

    rc, prop_out = _cli(
        ["propose", "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--out-proposal", str(proposals_dir), *common],
        capsys,
    )
    assert rc == 0 and prop_out["proposals_count"] == 2
    assert main(
        ["propose", "--ir-dir", str(ir_dir), "--package", "New Package", "--target-dialect", "duckdb",
         "--out-proposal", str(proposals_dir), *common, "--format", "md"]
    ) == 0
    md_out = capsys.readouterr().out
    assert "dbt_project/" in md_out and "airflow/dags/dag_new_package.py" in md_out

    convert = _convert_args(proposals_dir, ir_dir, dbt_dir, state_db)

    rc, out = _cli(convert, capsys)
    assert rc == 1 and out["result"] == "FAILED" and out["files_written"] == 0
    assert {d["code"] for d in out["diagnostics"]} == {"ODI-GEN-010"}

    _approve_all(proposals_dir, ir_dir, clear_blockers=False)
    rc, out = _cli(convert, capsys)
    codes = {d["code"] for d in out["diagnostics"]}
    assert rc == 1 and {"ODI-GEN-008", "ODI-GEN-011"} <= codes
    assert not list((dbt_dir / "models" / "marts").rglob("*.sql"))

    sources = yaml.safe_load(next((dbt_dir / "models" / "staging").rglob("*__sources.yml")).read_text())
    assert {t["name"] for t in sources["sources"][0]["tables"]} == {"ogg_deployment_history", "ogg_metadata"}
    assert (dbt_dir / "vendor" / "dbt_packages" / "dbt_utils" / "dbt_project.yml").is_file()

    for sf in sorted((dbt_dir / "models").rglob("*.sql")):
        assert sqlglot.parse_one(_strip_dbt_jinja(sf.read_text(encoding="utf-8")), read="duckdb") is not None
    dag_files = sorted((dbt_dir / "airflow" / "dags").glob("dag_*.py"))
    assert len(dag_files) == 2
    for df in dag_files:
        code = df.read_text(encoding="utf-8")
        ast.parse(code)
        assert "ExecutionMode.LOCAL" in code and "LoadMode.DBT_MANIFEST" in code and "schedule=None" in code
        assert "EmptyOperator" not in code

    solo_join = tmp_path / "solo_join"
    solo_join.mkdir()
    join_prop = next(
        p for p in proposals_dir.glob("*.yml") if HierarchyProposal.from_yaml(p).mapping_name == "New_Mapping"
    )
    (solo_join / join_prop.name).write_text(join_prop.read_text(encoding="utf-8"), encoding="utf-8")
    _approve_all(solo_join, ir_dir)
    rc_join, out_join = _cli(_convert_args(solo_join, ir_dir, tmp_path / "solo_join_dbt", state_db), capsys)
    assert rc_join == 1
    assert any(d["code"] == "ODI-GEN-007" and "JOIN.JOIN_CONDITION" in str(d) for d in out_join["diagnostics"])

    solo = tmp_path / "solo"
    solo.mkdir()
    one = next(p for p in proposals_dir.glob("*.yml") if p != join_prop)
    (solo / one.name).write_text(one.read_text(encoding="utf-8"), encoding="utf-8")
    _approve_all(solo, ir_dir)
    solo_convert = _convert_args(solo, ir_dir, tmp_path / "solo_dbt", state_db)
    rc, out = _cli(solo_convert, capsys)
    assert rc == 0, out["diagnostics"]
    mart = next((tmp_path / "solo_dbt" / "models" / "marts").rglob("*.sql")).read_text(encoding="utf-8")
    parsed = sqlglot.parse_one(_strip_dbt_jinja(mart), read="duckdb")
    assert [e.alias_or_name for e in parsed.expressions] == ["I_DEPLOYMENT_PROFILE"]

    data = yaml.safe_load((solo / one.name).read_text(encoding="utf-8"))
    data["source_sha256"] = "0" * 64
    (solo / one.name).write_text(yaml.safe_dump(data), encoding="utf-8")
    rc, out = _cli(solo_convert, capsys)
    assert rc == 1 and {d["code"] for d in out["diagnostics"]} == {"ODI-GEN-010"}


def test_deterministic_engine_on_adwc_sales_fact_analysis_and_guards() -> None:
    doc = load_odi_xml(ODI_FIXTURES / "odi_adwc_sample.xml")
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    sales_agg = next(m for m in maps if m.mapping_name == "MAP Load SALES FACT ANALYSIS")

    prop = build_hierarchy_proposal(sales_agg, target_dialect="duckdb")
    engine = DeterministicOdiEngine()
    res = engine.convert(sales_agg, prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    for gf in res.files:
        if gf.file_kind == "sql_model":
            assert sqlglot.parse_one(_strip_dbt_jinja(gf.content), read="duckdb") is not None
    ast.parse(build_cosmos_dag_file(sales_agg, prop).content)

    for m in maps:
        if m is sales_agg:
            continue
        r = engine.convert(m, build_hierarchy_proposal(m, target_dialect="duckdb"), ProjectConfig(target_dialect="duckdb"))
        assert r.status == "PARTIAL", m.mapping_name
        assert any(d.severity.value == "ERROR" for d in r.diagnostics)
