from __future__ import annotations

import json
from pathlib import Path

import pytest
import toon_format
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.egress_guard import EgressBlockedError
from inf2dbt.convert.llm_engine import (
    HybridLlmEngine,
    LlmResponse,
    load_prompt_pack,
    resolve_ca_bundle,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml, write_ir_directory
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies


def test_yaml_prompt_packs_load_cleanly() -> None:
    for fname in ("convert_hybrid.yml", "fix_dbt_errors.yml", "refactor_stateful_vars.yml"):
        pack = load_prompt_pack(fname)
        assert pack["prompt_version"] == "1.1"
        assert pack["target_runtime"] == "dbt-core-v1"
        assert "system_message" in pack
        assert len(pack.get("few_shots", [])) >= 2


def test_llm_engine_blocks_external_saas_before_any_call(employees_xml_path: Path) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]

    called = 0

    def _never_called(messages: list[dict[str, str]], model: str) -> LlmResponse:
        nonlocal called
        called += 1
        return LlmResponse(content="{}")

    engine = HybridLlmEngine(
        llm_config=LlmGatewayConfig(base_url="https://api.openai.com/v1"),
        llm_caller=_never_called,
    )
    with pytest.raises(EgressBlockedError) as exc_info:
        engine.convert(corpus.mappings[0], prop, "postgres", ProjectConfig())
    assert exc_info.value.diagnostic.code == "INF-SEC-001"
    assert called == 0


def test_llm_engine_bounded_autofix_heals_schema_freeze_and_restores_redactions() -> None:
    mapping = MappingIR(
        source_file="stateful.xml",
        source_sha256="f" * 64,
        folder_name="FIN",
        mapping_name="m_fin_delta",
        nodes=[
            NodeIR(
                instance_name="exp_delta",
                transformation_name="exp_delta",
                node_type="Expression",
                attributes={"Filter Condition": "host_ip = '10.99.88.77'"},
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(
                        name="v_diff",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount - v_prev",
                    ),
                    PortIR(
                        name="v_prev",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount",
                    ),
                ],
            ),
            NodeIR(
                instance_name="fct_delta",
                transformation_name="fct_delta",
                node_type="Target Definition",
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(name="o_delta", datatype="decimal", port_type="INPUT"),
                    PortIR(name="source_host", datatype="string", port_type="INPUT"),
                ],
            ),
        ],
    )
    prop = plan_corpus_hierarchies([mapping], [])[0]

    calls: list[list[dict[str, str]]] = []

    def _mock_gateway(messages: list[dict[str, str]], model: str) -> LlmResponse:
        calls.append(messages)
        assert "10.99.88.77" not in messages[-1]["content"]

        if len(calls) == 1:
            payload = {
                "files": [
                    {
                        "relative_path": "models/marts/fin/fct_delta.sql",
                        "file_kind": "sql_model",
                        "content": (
                            "{{ config(materialized='table') }}\n"
                            "select acct_id, IIF(acct_id > 0, 1, 0) as o_delta\n"
                            "from {{ ref('stg_fin__src') }}\n"
                        ),
                    }
                ],
                "diagnostics": [],
            }
            return LlmResponse(content=json.dumps(payload), input_tokens=400, output_tokens=120)

        assert "INF-VAL-002" in messages[-1]["content"]
        assert "INF-VAL-001" in messages[-1]["content"]
        payload = {
            "files": [
                {
                    "relative_path": "models/marts/fin/fct_delta.sql",
                    "file_kind": "sql_model",
                    "content": (
                        "{{ config(materialized='table') }}\n"
                        "select\n"
                        "    acct_id,\n"
                        "    amount - lag(amount) over ("
                        "partition by acct_id order by acct_id) as o_delta,\n"
                        "    '__INF_LIT_001__' as source_host\n"
                        "from {{ ref('stg_fin__src') }}\n"
                    ),
                }
            ],
            "diagnostics": [],
        }
        return LlmResponse(content=json.dumps(payload), input_tokens=500, output_tokens=150)

    cfg = ProjectConfig(
        target_dialect="postgres",
        schema_freeze=True,
        llm=LlmGatewayConfig(
            base_url="https://127.0.0.1:4000/v1",
            max_fix_attempts=2,
            redact_literals=True,
        ),
    )
    engine = HybridLlmEngine(llm_caller=_mock_gateway)
    res = engine.convert(mapping, prop, "postgres", cfg)

    assert res.status == "CONVERTED"
    assert len(calls) == 2
    assert "window functions" in calls[0][0]["content"].lower()
    assert engine.last_metrics.attempts_used == 2
    assert engine.last_metrics.input_tokens == 900
    assert engine.last_metrics.output_tokens == 270
    assert "'10.99.88.77' as source_host" in res.files[0].content


def test_llm_engine_stops_after_max_fix_attempts_exhausted() -> None:
    mapping = MappingIR(
        source_file="bad.xml",
        source_sha256="e" * 64,
        folder_name="FIN",
        mapping_name="m_bad",
        nodes=[
            NodeIR(
                instance_name="tgt_bad",
                transformation_name="tgt_bad",
                node_type="Target Definition",
                ports=[PortIR(name="id", datatype="integer", port_type="INPUT")],
            )
        ],
    )
    prop = plan_corpus_hierarchies([mapping], [])[0]
    call_count = 0

    def _always_broken(messages: list[dict[str, str]], model: str) -> LlmResponse:
        nonlocal call_count
        call_count += 1
        return LlmResponse(
            content=json.dumps(
                {
                    "files": [
                        {
                            "relative_path": "models/marts/fin/tgt_bad.sql",
                            "file_kind": "sql_model",
                            "content": "select * from broken_src",
                        }
                    ],
                    "diagnostics": [],
                }
            )
        )

    cfg = ProjectConfig(
        schema_freeze=True,
        llm=LlmGatewayConfig(base_url="http://localhost:4000/v1", max_fix_attempts=2),
    )
    engine = HybridLlmEngine(llm_caller=_always_broken)
    res = engine.convert(mapping, prop, "postgres", cfg)

    assert call_count == 3
    assert engine.last_metrics.attempts_used == 3
    assert res.status == "PARTIAL"
    assert any(d.code == "INF-VAL-002" for d in res.diagnostics)


def test_cli_inspect_and_validate_toon_pass_and_fail(
    employees_numeric_key_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    bundle = split_powermart_xml(load_powermart_xml(employees_numeric_key_xml_path))
    corpus = normalize_bundles([bundle])
    write_ir_directory(ir_dir, corpus.mappings, corpus.workflows)

    rc_inspect = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            "m_employees_load",
            "--prune",
            "--redact-literals",
            "--subgraph",
            "dim_departments_INS",
            "--format",
            "toon",
        ]
    )
    assert rc_inspect == 0
    inspected = toon_format.decode(capsys.readouterr().out)
    assert inspected["mapping"] == "m_employees_load"
    assert inspected["pruned"] is True
    assert "AGGTRANS" in inspected["chunks"][0]["nodes"]

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(proposals_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()
    for proposal_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(proposal_file)
    assert (
        main(
            [
                "convert",
                "--proposal",
                str(proposals_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(dbt_dir),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_val == 0
    val_out = toon_format.decode(capsys.readouterr().out)
    assert val_out["status"] == "PASS"
    assert val_out["errors"] == 0
    assert val_out["schema_contracts_checked"] == 2
    assert val_out["offline_stub_tables"] == 1
    assert val_out["models_explained"] == 4

    dept_sql = dbt_dir / "models" / "marts" / "conversion_from_infa" / "dim_departments.sql"
    dept_sql.write_text(
        "-- Source: folder=Conversion_From_Infa | workflow=wf_m_employees_load "
        "| mapping=m_employees_load\n"
        "select dept_id, dept_name from exp_finalize\n",
        encoding="utf-8",
    )
    rc_val_fail = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_val_fail == 1
    fail_out = toon_format.decode(capsys.readouterr().out)
    assert fail_out["status"] == "FAIL"
    assert fail_out["errors"] >= 1
    assert any(d["code"] == "INF-VAL-002" for d in fail_out["diagnostics"])

    pkg_text = (dbt_dir / "packages.yml").read_text(encoding="utf-8")
    assert "local: vendor/dbt_utils" in pkg_text
    assert "local: vendor/audit_helper_ext" in pkg_text


def test_airgap_ca_bundle_and_env_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_CA_BUNDLE", raising=False)
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    assert resolve_ca_bundle() is None

    monkeypatch.setenv("SSL_CERT_FILE", "/etc/ssl/certs/corp.pem")
    assert resolve_ca_bundle() == "/etc/ssl/certs/corp.pem"

    monkeypatch.setenv("LLM_CA_BUNDLE", "/etc/pki/llm-gateway-ca.pem")
    assert resolve_ca_bundle() == "/etc/pki/llm-gateway-ca.pem"
    assert resolve_ca_bundle("/custom/ca.pem") == "/custom/ca.pem"
