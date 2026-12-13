from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.deterministic import DeterministicConversionEngine, emit_project_scaffolding
from inf2dbt.convert.expr_translator import translate_expression
from inf2dbt.convert.llm_engine import HybridLlmEngine
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.diagnostics import EmittedFile, ErrorSeverity
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    UnsafeReconcileConfigError,
    safe_table_ref,
    safe_where_filter,
)
from inf2dbt.reconcile.runner import run_duckdb_reconciliation
from inf2dbt.validate.static_validator import validate_emitted_files

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "informatica"


def _approve_all(proposals_dir: Path) -> None:
    for p in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(p)


def test_p0_1_incremental_models_emit_on_schema_change_fail(employees_xml_path: Path) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    res = DeterministicConversionEngine().convert(
        corpus.mappings[0], prop, "oracle", ProjectConfig(target_dialect="oracle")
    )
    dim_dept = next(f for f in res.files if f.relative_path.name == "dim_departments.sql")
    assert "materialized='incremental'" in dim_dept.content
    assert "on_schema_change='fail'" in dim_dept.content


def test_p0_1_static_validator_rejects_incremental_contract_without_on_schema_change() -> None:
    files = [
        EmittedFile(
            relative_path=Path("models/marts/hr/dim_x.sql"),
            content="{{ config(materialized='incremental', unique_key=['id']) }}\nselect 1 as id",
            file_kind="sql_model",
        ),
        EmittedFile(
            relative_path=Path("models/marts/hr/_hr__models.yml"),
            content=(
                "version: 2\n"
                "models:\n"
                "  - name: dim_x\n"
                "    config:\n"
                "      contract:\n"
                "        enforced: true\n"
                "    columns:\n"
                "      - name: id\n"
                "        data_type: integer\n"
            ),
            file_kind="schema_yml",
        ),
    ]
    report = validate_emitted_files(files, target_dialect="postgres", schema_freeze=True)
    assert any(
        d.code == "INF-VAL-002" and "on_schema_change" in d.message for d in report.diagnostics
    )


def test_p0_2_multi_wave_conversion_preserves_prior_selectors_and_vars(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], employees_numeric_key_xml_path: Path
) -> None:
    emp_xml = employees_numeric_key_xml_path
    comp_xml = FIXTURES_DIR / "hhs_comptime.xml"
    ir1, ir2 = tmp_path / "ir1", tmp_path / "ir2"
    prop1, prop2 = tmp_path / "prop1", tmp_path / "prop2"
    dbt_dir = tmp_path / "dbt_proj"
    db = tmp_path / "state.db"

    assert (
        main(["ingest", "--input", str(emp_xml), "--out-ir", str(ir1), "--state-db", str(db)]) == 0
    )
    assert (
        main(["propose", "--ir-dir", str(ir1), "--out-proposal", str(prop1), "--state-db", str(db)])
        == 0
    )
    _approve_all(prop1)
    assert (
        main(
            [
                "convert",
                "--proposal",
                str(prop1),
                "--ir-dir",
                str(ir1),
                "--target-dialect",
                "oracle",
                "--dbt-dir",
                str(dbt_dir),
                "--state-db",
                str(db),
            ]
        )
        == 0
    )

    assert (
        main(["ingest", "--input", str(comp_xml), "--out-ir", str(ir2), "--state-db", str(db)]) == 0
    )
    assert (
        main(["propose", "--ir-dir", str(ir2), "--out-proposal", str(prop2), "--state-db", str(db)])
        == 0
    )
    _approve_all(prop2)
    main(
        [
            "convert",
            "--proposal",
            str(prop2),
            "--ir-dir",
            str(ir2),
            "--target-dialect",
            "oracle",
            "--dbt-dir",
            str(dbt_dir),
            "--state-db",
            str(db),
        ]
    )
    capsys.readouterr()

    selectors = yaml.safe_load((dbt_dir / "selectors.yml").read_text(encoding="utf-8"))["selectors"]
    selector_names = {s["name"] for s in selectors}
    assert "wf_m_employees_load" in selector_names
    assert any("comptime" in name.lower() for name in selector_names)

    proj = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    assert "var100" in (proj.get("vars") or {})

    val_rc = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "oracle",
            "--schema-freeze",
            "false",
            "--offline-stubs",
            "--state-db",
            str(db),
        ]
    )
    capsys.readouterr()
    assert val_rc == 0


def test_p0_3_oracle_md5_and_sized_varchar2_and_static_checks() -> None:
    md5_res = translate_expression("MD5(department_nm)", target_dialect="oracle")
    assert "STANDARD_HASH" in md5_res.sql.upper()
    assert "RAWTOHEX" in md5_res.sql.upper()
    assert "MD5(" not in md5_res.sql.upper()

    is_num = translate_expression("IS_NUMBER(ssn)", target_dialect="oracle")
    assert "VARCHAR2(4000)" in is_num.sql.upper()
    assert "AS VARCHAR2)" not in is_num.sql.upper()

    to_ch = translate_expression(
        "TO_CHAR(emp_id)", target_dialect="oracle", col_types={"emp_id": "string"}
    )
    assert to_ch.diagnostics == []
    assert "VARCHAR2(4000)" in to_ch.sql.upper()
    assert "AS VARCHAR2)" not in to_ch.sql.upper()

    is_dt = translate_expression("IS_DATE(dt)", target_dialect="oracle")
    assert "VARCHAR2(4000)" in is_dt.sql.upper()
    assert "<> ''" not in is_dt.sql

    bad_oracle = EmittedFile(
        relative_path=Path("models/marts/hr/bad_ora.sql"),
        content="select MD5(a) as h, CAST(b AS VARCHAR2) as s from dual",
        file_kind="sql_model",
    )
    report = validate_emitted_files([bad_oracle], target_dialect="oracle", schema_freeze=False)
    msgs = [d.message for d in report.diagnostics if d.severity == ErrorSeverity.ERROR]
    assert any("ORA-00904" in m for m in msgs)
    assert any("ORA-00906" in m for m in msgs)


def test_p0_4_truncate_no_pk_unique_key_non_pk_warning_and_override(
    employees_xml_path: Path,
) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    res = DeterministicConversionEngine().convert(
        corpus.mappings[0], prop, "oracle", ProjectConfig(target_dialect="oracle")
    )
    dim_dept = next(f for f in res.files if f.relative_path.name == "dim_departments.sql")
    dim_party = next(f for f in res.files if f.relative_path.name == "dim_party.sql")

    assert "incremental_strategy='append'" in dim_dept.content
    assert "unique_key" not in dim_dept.content
    assert "infa_tgt.dept_id = ins_src.dept_id" in dim_dept.content
    assert "WARNING(inf2dbt)" in dim_party.content
    assert any(
        d.severity == ErrorSeverity.WARNING and "duplicate rows" in d.message
        for d in res.diagnostics
    )

    ov = OverridesConfig(materialization_overrides={"dim_party": "table"})
    prop_ov = plan_corpus_hierarchies(corpus.mappings, corpus.workflows, overrides=ov)[0]
    res_ov = DeterministicConversionEngine().convert(
        corpus.mappings[0],
        prop_ov,
        "oracle",
        ProjectConfig(target_dialect="oracle", overrides=ov),
    )
    dim_party_ov = next(f for f in res_ov.files if f.relative_path.name == "dim_party.sql")
    assert "materialized='table'" in dim_party_ov.content


def test_p0_5_hhs_ehrp2biis_lookup_overrides_ports_and_source_columns() -> None:
    xml_path = FIXTURES_DIR / "hhs_ehrp2biis_update.xml"
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(
        target_dialect="oracle",
        source_relations={
            k: list(v)
            for k, v in __import__(
                "inf2dbt.convert.deterministic", fromlist=["source_relation_index"]
            )
            .source_relation_index(corpus.mappings)
            .items()
        },
    )
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, "oracle", cfg)
    all_sql = "\n".join(f.content for f in res.files if f.file_kind == "sql_model")

    assert "PS_GVT_EE_DATA_TRK A" not in "\n".join(d.message for d in res.diagnostics)
    assert "source('ehrp2biis', 'ps_gvt_ee_data_trk')" in all_sql
    assert "source('ehrp2biis', 'ps_gvt_pers_data')" in all_sql
    assert "source('ehrp2biis', 'ps_jpm_jp_items')" in all_sql

    assert "select ehrp_year, ehrp_seq_number, 1 as lkp_hit__" in all_sql.lower()
    assert "ehrp_seq_number, o_current_year" not in all_sql.lower()
    assert "gvt_trk_sequence asc" not in all_sql.lower()

    import re

    ref_srcs = {
        (m.group(1), m.group(2))
        for ef in res.files
        for m in re.finditer(r"source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", ef.content)
    }
    scaff = emit_project_scaffolding(
        [prop],
        corpus.mappings,
        target_dialect="oracle",
        project_config=cfg,
        referenced_sources=ref_srcs,
    )
    ehrp_src = next(f for f in scaff if f.relative_path.name == "_ehrp2biis__sources.yml")
    src_doc = yaml.safe_load(ehrp_src.content)
    tables_by_name = {t["name"]: t for t in src_doc["sources"][0]["tables"]}
    assert len(tables_by_name["sequence_num_tbl"]["columns"]) >= 2
    assert len(tables_by_name["ps_gvt_employment"]["columns"]) >= 5
    assert "o_current_year" not in {
        c["name"] for c in tables_by_name["sequence_num_tbl"]["columns"]
    }


def test_p0_5_hhs_pay_calendar_self_read_override_rewrites_to_source_while_blocking() -> None:
    xml_path = FIXTURES_DIR / "hhs_pay_calendar.xml"
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    m_set = next(m for m in corpus.mappings if m.mapping_name == "m_Pay_Calendar_Set_Pay_Calendar")
    res = DeterministicConversionEngine().convert(
        m_set, prop, "oracle", ProjectConfig(target_dialect="oracle")
    )
    assert res.status == "PARTIAL"
    assert any("reads its own target table" in d.message for d in res.diagnostics)
    sql = "\n".join(f.content for f in res.files if f.file_kind == "sql_model")
    assert "source('ora_biis', 'pay_period')" in sql


def test_p0_8_reconcile_tier4_fails_on_duplicate_join_keys() -> None:
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (id INT, v VARCHAR); INSERT INTO s VALUES (1, 'a'), (1, 'a')")
        con.execute("CREATE TABLE t (id INT, v VARCHAR); INSERT INTO t VALUES (1, 'a')")
        suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(
                    model_name="m_dup",
                    source_table="s",
                    target_table="t",
                    join_columns=["id"],
                )
            ]
        )
        res = run_duckdb_reconciliation(suite, con=con, tier="data")
        assert res.passed is False
        assert res.tier_results[0].verdict == "FAIL"
        assert any("Duplicate join keys" in d.message for d in res.diagnostics)
    finally:
        con.close()


@pytest.mark.parametrize(
    "bad_table",
    [
        "s; DROP TABLE t",
        "s -- comment",
        "(SELECT * FROM s)",
        "s UNION SELECT * FROM t",
    ],
)
def test_p0_8_safe_table_ref_rejects_sql_injection(bad_table: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_table_ref(bad_table, "duckdb")


@pytest.mark.parametrize(
    "bad_filter",
    [
        "1=1; DROP TABLE t",
        "1=1 -- bypass",
        "id IN (SELECT id FROM secret)",
        "read_csv('/etc/passwd') IS NOT NULL",
        "id",
    ],
)
def test_p0_8_safe_where_filter_rejects_sql_injection(bad_filter: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_where_filter(bad_filter, "duckdb")


def test_p0_8_runner_blocks_unsafe_filter_and_self_compare() -> None:
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (id INT); INSERT INTO s VALUES (1)")
        con.execute("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)")
        bad_suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(
                    model_name="m_inj",
                    source_table="s",
                    target_table="t",
                    source_filter="1=1; DROP TABLE t",
                )
            ]
        )
        res = run_duckdb_reconciliation(bad_suite, con=con, tier="count")
        assert res.passed is False
        assert res.tier_results[0].verdict == "NOT_RUN"

        self_suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(model_name="m_self", source_table="s", target_table="s")
            ]
        )
        res_self = run_duckdb_reconciliation(self_suite, con=con, tier="count")
        assert res_self.passed is False
        assert res_self.tier_results[0].verdict == "NOT_RUN"
    finally:
        con.close()


def test_p0_9_llm_model_env_and_pct_tol_percentage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_MODEL", "deepseek-coder")
    eng = HybridLlmEngine()
    assert eng._effective_config(ProjectConfig()).model == "deepseek-coder"

    monkeypatch.setenv("LLM_MODEL", "qwen3-coder-32b")
    assert eng._effective_config(ProjectConfig()).model == "qwen3-coder-32b"

    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (id INT, amt DOUBLE); INSERT INTO s VALUES (1, 100.0)")
        con.execute("CREATE TABLE t (id INT, amt DOUBLE); INSERT INTO t VALUES (1, 100.9)")
        suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(
                    model_name="m_pct",
                    source_table="s",
                    target_table="t",
                    join_columns=["id"],
                    threshold_columns={"amt": ThresholdRule(pct_tol=1.0)},
                )
            ]
        )
        assert run_duckdb_reconciliation(suite, con=con, tier="all").passed is True
        con.execute("UPDATE t SET amt = 102.0 WHERE id = 1")
        assert run_duckdb_reconciliation(suite, con=con, tier="all").passed is False
    finally:
        con.close()


def test_p1_staging_newline_shared_intermediate_and_oracle_19c_guards(
    employees_xml_path: Path,
) -> None:
    from inf2dbt.convert.deterministic import source_relation_index

    corpus_emp = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop_emp = plan_corpus_hierarchies(corpus_emp.mappings, corpus_emp.workflows)[0]
    res_emp = DeterministicConversionEngine().convert(
        corpus_emp.mappings[0], prop_emp, "oracle", ProjectConfig(target_dialect="oracle")
    )
    stg = next(f for f in res_emp.files if f.relative_path.name == "stg_hr__employees.sql")
    assert "source('hr', 'employees') }}\n)" in stg.content
    int_emp = next(
        f for f in res_emp.files if f.relative_path.name == "int_employees_load__enriched.sql"
    )
    dim_party = next(f for f in res_emp.files if f.relative_path.name == "dim_party.sql")
    dim_dept = next(f for f in res_emp.files if f.relative_path.name == "dim_departments.sql")
    assert "sq_employees as (" in int_emp.content.lower()
    assert "ref('int_employees_load__enriched')" in dim_party.content
    assert "ref('int_employees_load__enriched')" in dim_dept.content
    assert "sq_employees as (" not in dim_party.content.lower()
    assert "sq_employees as (" not in dim_dept.content.lower()

    corpus_ehrp = normalize_bundles(
        [split_powermart_xml(load_powermart_xml(FIXTURES_DIR / "hhs_ehrp2biis_update.xml"))]
    )
    prop_ehrp = plan_corpus_hierarchies(corpus_ehrp.mappings, corpus_ehrp.workflows)[0]
    cfg_ehrp = ProjectConfig(
        target_dialect="oracle",
        source_relations={
            k: list(v) for k, v in source_relation_index(corpus_ehrp.mappings).items()
        },
    )
    res_ehrp = DeterministicConversionEngine().convert(
        corpus_ehrp.mappings[0], prop_ehrp, "oracle", cfg_ehrp
    )
    int_ehrp = next(
        f for f in res_ehrp.files if f.relative_path.name == "int_ehrp2biis_update__enriched.sql"
    )
    assert "lkp_ps_gvt_employment" in int_ehrp.content.lower()
    assert "sq_ps_gvt_job" in int_ehrp.content.lower()
    # Oracle 19c forbids `AS` before table/subquery aliases (ORA-00933) and leading-underscore
    # unquoted identifiers (ORA-00911).
    assert " as u\n" not in int_ehrp.content.lower()
    assert " as lkp\n" not in int_ehrp.content.lower()
    assert ") as lkp_ov" not in int_ehrp.content.lower()
    assert ") as lkp_ranked" not in int_ehrp.content.lower()
    assert "_lkp_ov" not in int_ehrp.content.lower()
    assert "_lkp_hit" not in int_ehrp.content.lower()
    assert "_lkp_rn" not in int_ehrp.content.lower()
    assert "_lkp_ranked" not in int_ehrp.content.lower()

    for mart_name in (
        "nwk_action_primary_tbl.sql",
        "nwk_action_secondary_tbl.sql",
        "ehrp_recs_tracking_tbl.sql",
    ):
        mart = next(f for f in res_ehrp.files if f.relative_path.name == mart_name)
        assert "ref('int_ehrp2biis_update__enriched')" in mart.content
        assert "lkp_ps_gvt_employment" not in mart.content.lower()
        assert "sq_ps_gvt_job as (" not in mart.content.lower()

    bad_ora19 = EmittedFile(
        relative_path=Path("models/marts/hr/bad_ora19.sql"),
        content="select row_number() over () as rn from src as s",
        file_kind="sql_model",
    )
    rep19 = validate_emitted_files([bad_ora19], target_dialect="oracle", schema_freeze=False)
    msgs = [d.message for d in rep19.diagnostics if d.severity == ErrorSeverity.ERROR]
    assert any("ORA-30485" in m for m in msgs)
    assert any("ORA-00933" in m for m in msgs)
