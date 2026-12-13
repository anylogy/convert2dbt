from __future__ import annotations

import subprocess
from pathlib import Path

from inf2dbt.convert.dbt_emitter import write_emitted_files
from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    emit_project_scaffolding,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import run_dbt_compile, run_offline_duckdb_explain
from inf2dbt.validate.recce_runner import run_recce_checks
from inf2dbt.validate.static_validator import validate_emitted_files


def test_static_validator_catches_jinja_yaml_ast_sql_and_schema_freeze(
    employees_xml_path: Path,
) -> None:
    mapping = normalize_bundles(
        [split_powermart_xml(load_powermart_xml(employees_xml_path))]
    ).mappings[0]

    bad_files = [
        EmittedFile(
            relative_path=Path("models/staging/hr/bad_jinja.sql"),
            content="select * from {{ ref('unclosed' }",
            file_kind="sql_model",
        ),
        EmittedFile(
            relative_path=Path("models/marts/hr/_hr__models.yml"),
            content="version: 2\nmodels:\n  - name: [unclosed\n",
            file_kind="schema_yml",
        ),
        EmittedFile(
            relative_path=Path("airflow/dags/dag_broken.py"),
            content="def broken(:\n    pass\n",
            file_kind="cosmos_dag",
        ),
        EmittedFile(
            relative_path=Path("models/intermediate/hr/int_bad.sql"),
            content="select IIF(a = 1, 'Y', 'N') as flag from stg_hr__employees",
            file_kind="sql_model",
        ),
        EmittedFile(
            relative_path=Path("models/marts/conversion_from_infa/dim_departments.sql"),
            content=(
                "-- Source: folder=Conversion_From_Infa | workflow=wf_m_employees_load "
                "| mapping=m_employees_load\n"
                "select dept_id, renamed_col as wrong_name from exp_finalize\n"
            ),
            file_kind="sql_model",
        ),
        EmittedFile(
            relative_path=Path("models/marts/conversion_from_infa/dim_party.sql"),
            content=(
                "-- Source: folder=Conversion_From_Infa | workflow=wf_m_employees_load "
                "| mapping=m_employees_load\n"
                "select * from exp_2\n"
            ),
            file_kind="sql_model",
        ),
    ]

    report = validate_emitted_files(
        bad_files,
        target_dialect="postgres",
        mappings=[mapping],
        schema_freeze=True,
    )
    assert report.passed is False
    codes = [d.code for d in report.diagnostics]
    assert codes.count("INF-VAL-003") == 3
    assert "INF-VAL-001" in codes
    assert codes.count("INF-VAL-002") >= 3


def test_offline_duckdb_source_stubs_and_mocked_dbt_and_recce(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(target_dialect="duckdb", schema_freeze=True)
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, "duckdb", cfg)
    scaffolding = emit_project_scaffolding(
        [prop], corpus.mappings, target_dialect="duckdb", project_config=cfg
    )
    dbt_dir = tmp_path / "dbt_proj"
    write_emitted_files(dbt_dir, scaffolding + res.files)

    stub_res = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert stub_res.passed is True, [d.message for d in stub_res.diagnostics]
    assert stub_res.stub_tables_created == 1
    assert stub_res.models_total == len(list((dbt_dir / "models").rglob("*.sql")))
    assert stub_res.models_explained == stub_res.models_total > 1

    def _fail_runner(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        if cmd[-1] == "--version":
            return subprocess.CompletedProcess(
                cmd, 0, stdout="Core:\n  - installed: 1.12.8\n", stderr=""
            )
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="Compilation Error in model")

    fake_dbt = tmp_path / "dbt"
    fake_dbt.write_text("#!/bin/sh\n", encoding="utf-8")
    compile_fail = run_dbt_compile(
        dbt_dir,
        dbt_executable=str(fake_dbt),
        offline_stubs=True,
        runner=_fail_runner,
    )
    assert compile_fail.passed is False
    assert any(d.code == "INF-VAL-003" for d in compile_fail.diagnostics)

    def _ok_recce(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(cmd, 0, stdout="All Recce checks passed", stderr="")

    recce_ok = run_recce_checks(dbt_dir, recce_executable="recce", runner=_ok_recce)
    assert recce_ok.passed is True
    assert recce_ok.recce_available is True

    recce_fail = run_recce_checks(dbt_dir, recce_executable="recce", runner=_fail_runner)
    assert recce_fail.passed is False
    assert any(d.code == "INF-VAL-003" for d in recce_fail.diagnostics)
