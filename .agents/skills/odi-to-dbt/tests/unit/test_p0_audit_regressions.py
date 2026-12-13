from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.egress_guard import EgressBlockedError
from odi2dbt.convert.llm_engine import HybridLlmEngine, _make_request_guard
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import ProjectConfig
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal


def test_p0_1_incremental_mart_sets_on_schema_change_fail(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    cust_dim = next(m for m in maps if m.mapping_name == "MAP Load Customer Dim")
    prop = build_hierarchy_proposal(cust_dim, target_dialect="oracle")
    res = DeterministicOdiEngine().convert(cust_dim, prop, ProjectConfig(target_dialect="oracle"))
    mart = next(f for f in res.files if f.relative_path.name == "cust_dim.sql")
    assert "materialized='incremental'" in mart.content
    assert "on_schema_change='fail'" in mart.content


def test_p0_6_llm_client_disables_redirects_env_proxies_and_enforces_request_hook() -> None:
    engine = HybridLlmEngine(
        base_url="https://llm-gateway.example.internal/v1",
        allowed_hosts=["llm-gateway.example.internal"],
    )
    client = engine._build_client("DW/MAP_X")
    http_client = client._client
    assert http_client.follow_redirects is False
    assert http_client._trust_env is False
    assert len(http_client.event_hooks.get("request", [])) >= 1

    guard = _make_request_guard(
        "https://llm-gateway.example.internal/v1",
        allowed_hosts=["llm-gateway.example.internal"],
        allow_external_egress=False,
        source_artifact="DW/MAP_X",
    )
    guard(SimpleNamespace(url="https://llm-gateway.example.internal/v1/chat/completions"))
    with pytest.raises(EgressBlockedError) as exc_info:
        guard(SimpleNamespace(url="https://api.openai.com/v1/chat/completions"))
    assert exc_info.value.diagnostic.code == "ODI-SEC-001"


def test_p0_7_shared_source_staging_views_project_full_physical_snpcol_schema(
    odi_fixtures_dir: Path,
) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    m_fact = next(m for m in maps if m.mapping_name == "MAP Load SALES FACT")
    m_anly = next(m for m in maps if m.mapping_name == "MAP Load SALES FACT ANALYSIS")

    eng = DeterministicOdiEngine()
    res_fact = eng.convert(m_fact, build_hierarchy_proposal(m_fact, target_dialect="oracle"), ProjectConfig(target_dialect="oracle"))
    res_anly = eng.convert(m_anly, build_hierarchy_proposal(m_anly, target_dialect="oracle"), ProjectConfig(target_dialect="oracle"))

    stg_fact = next(f for f in res_fact.files if f.relative_path.name == "stg_adwc_odi__cust_dim.sql")
    stg_anly = next(f for f in res_anly.files if f.relative_path.name == "stg_adwc_odi__cust_dim.sql")
    assert stg_fact.content == stg_anly.content
    assert "SRC_CUST_ID" in stg_fact.content
    assert "CUST_REGION" in stg_fact.content


def test_p0_9_llm_engine_reads_llm_model_env_var(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_MODEL", "deepseek-coder")
    assert HybridLlmEngine().model == "deepseek-coder"

    monkeypatch.setenv("LLM_MODEL", "qwen3-coder-32b")
    assert HybridLlmEngine().model == "qwen3-coder-32b"


def test_p0_9_pct_tol_is_percentage_matching_inf2dbt() -> None:
    import duckdb

    from odi2dbt.reconcile.runner import (
        ColumnThresholdConfig,
        ReconcileSuiteConfig,
        ReconcileTableConfig,
        run_duckdb_reconciliation,
    )

    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (id INT, amt DECIMAL(18,2)); INSERT INTO s VALUES (1, 100.00)")
        con.execute("CREATE TABLE t (id INT, amt DECIMAL(18,2)); INSERT INTO t VALUES (1, 100.90)")
        suite = ReconcileSuiteConfig(
            tables=[
                ReconcileTableConfig(
                    model_name="m_pct",
                    source_table="s",
                    target_table="t",
                    join_columns=["id"],
                    thresholds={"amt": ColumnThresholdConfig(pct_tol=1.0)},
                )
            ]
        )
        assert run_duckdb_reconciliation(suite, con=con, tier="all").passed is True
        con.execute("UPDATE t SET amt = 102.00 WHERE id = 1")
        assert run_duckdb_reconciliation(suite, con=con, tier="all").passed is False
    finally:
        con.close()


def test_p1_mode_a_analysis_uses_adapter_get_relation_and_cosmos_uses_selector(
    odi_fixtures_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
    from odi2dbt.reconcile.reladiff_adapter import build_audit_helper_test_file

    gf = build_audit_helper_test_file(
        model_name="dim_customer",
        source_relation="legacy_dw.dim_customer",
        target_relation="analytics.dim_customer",
        join_columns=["cust_id"],
    )
    assert gf.relative_path == Path("analyses/reconcile/recon_dim_customer.sql")
    assert "adapter.get_relation(" in gf.content
    assert "schema='legacy_dw'" in gf.content
    assert "identifier='dim_customer'" in gf.content

    doc = load_odi_xml(odi_fixtures_dir / "odi_single_mapping_join.xml")
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    prop = build_hierarchy_proposal(maps[0], target_dialect="oracle")
    dag_file = build_cosmos_dag_file(maps[0], prop)
    assert "manifest_path=_dbt_manifest_slice(DBT_GROUP_ID)" in dag_file.content
    assert "selector=" not in dag_file.content
    assert 'select=["selector:' not in dag_file.content
    assert "select=['selector:" not in dag_file.content

    monkeypatch.delenv("LLM_CA_BUNDLE", raising=False)
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.setenv("SSL_CERT_FILE", "/etc/pki/corp-ca.pem")
    assert HybridLlmEngine().ca_bundle == "/etc/pki/corp-ca.pem"
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/etc/pki/requests-ca.pem")
    assert HybridLlmEngine().ca_bundle == "/etc/pki/requests-ca.pem"


def test_p1_oracle_19c_static_guards_and_reconcile_table_alias(tmp_path: Path) -> None:
    from odi2dbt.reconcile.canonicalizer import ColumnSpec
    from odi2dbt.reconcile.query_builder import build_duplicate_key_sql
    from odi2dbt.validate.static_validator import validate_dbt_project_static

    dup_sql = build_duplicate_key_sql("DW.CUST_DIM", [ColumnSpec("id", "ID", "NUMBER", "numeric")], dialect="oracle")
    assert dup_sql.endswith(") d")
    assert not dup_sql.endswith(") AS d")

    proj = tmp_path / "ora_proj"
    (proj / "models" / "marts" / "dw").mkdir(parents=True)
    (proj / "dbt_project.yml").write_text("name: ora_proj\nversion: '1.0.0'\nconfig-version: 2\n", encoding="utf-8")
    (proj / "models" / "marts" / "dw" / "bad.sql").write_text(
        "select row_number() over () as rn, MD5(a) as h, CAST(b AS VARCHAR2) as s from dual\n",
        encoding="utf-8",
    )
    rep = validate_dbt_project_static(proj, target_dialect="oracle", schema_freeze=False, explain=False)
    msgs = [d.message for d in rep.diagnostics]
    assert any("ORA-30485" in m for m in msgs)
    assert any("ORA-00904" in m for m in msgs)
    assert any("ORA-00906" in m for m in msgs)


def test_p0_6_fix_preserves_partial_when_draft_has_unresolved_error() -> None:
    import json

    from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, MappingIR

    m = MappingIR(
        source_file="no_ikm.xml",
        source_sha256="a" * 64,
        folder_name="DEMO",
        mapping_name="MAP_NO_IKM",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="A",
                attributes=[AttributeIR(attr_id="s1", name="ID", datatype="NUMBER")],
            ),
            ComponentIR(
                comp_id="2",
                name="TGT_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_A",
                attributes=[AttributeIR(attr_id="t1", name="ID", datatype="NUMBER", expression="SRC_A.ID")],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp="TGT_A", to_cp="I")],
    )
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    cfg = ProjectConfig(target_dialect="duckdb")
    mart_rel = "models/marts/demo/dim_a.sql"
    reply = json.dumps(
        {mart_rel: "{{ config(materialized='table') }}\nselect ID as ID from {{ ref('stg_raw__a') }}"}
    )

    class _FakeCompletions:
        def create(self, **kwargs: object) -> object:
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content=reply))],
                usage=SimpleNamespace(prompt_tokens=10, completion_tokens=10),
            )

    fake_client = SimpleNamespace(chat=SimpleNamespace(completions=_FakeCompletions()))
    engine = HybridLlmEngine(
        base_url="https://llm-gateway.example.internal/v1",
        allowed_hosts=["llm-gateway.example.internal"],
        client=fake_client,
    )
    res1 = engine.convert(m, prop, cfg)
    assert res1.status == "PARTIAL"
    res2 = engine.fix(m, res1, [], cfg)
    assert res2.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-011" for d in res2.diagnostics)
