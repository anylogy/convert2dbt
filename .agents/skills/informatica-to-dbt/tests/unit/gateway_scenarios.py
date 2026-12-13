from __future__ import annotations

import json
from typing import Any

from gateway_record import GatewaySettings, Scenario

from inf2dbt.convert.egress_guard import validate_api_endpoint
from inf2dbt.convert.llm_engine import (
    HybridLlmEngine,
    _assemble_messages,
    _build_openai_caller,
    _call_gateway,
    load_prompt_pack,
)
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies

SKILL = "informatica-to-dbt"
UNKNOWN_MODEL = "inf2dbt-record-unknown-model"
MART = "models/marts/fin/fct_delta.sql"


def scenario_mapping() -> MappingIR:
    return MappingIR(
        source_file="record.xml",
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


def _llm_cfg(settings: GatewaySettings, model: str | None = None) -> LlmGatewayConfig:
    return LlmGatewayConfig(
        base_url=settings.base_url,
        model=model or settings.model,
        allowed_api_hosts=settings.allowed_hosts,
        ca_bundle=settings.ca_bundle,
        timeout_seconds=settings.timeout,
        max_fix_attempts=1,
        redact_literals=True,
    )


def _convert(settings: GatewaySettings, model: str | None = None) -> Any:
    mapping = scenario_mapping()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    cfg = ProjectConfig(
        target_dialect="postgres", schema_freeze=True, llm=_llm_cfg(settings, model)
    )
    return HybridLlmEngine(api_key=settings.api_key).convert(mapping, prop, "postgres", cfg)


def _fix(settings: GatewaySettings) -> Any:
    url = validate_api_endpoint(settings.base_url, allowed_api_hosts=settings.allowed_hosts)
    caller = _build_openai_caller(
        url,
        settings.api_key or "",
        ca_bundle=settings.ca_bundle,
        timeout_seconds=settings.timeout,
        allowed_api_hosts=settings.allowed_hosts,
    )
    payload = {
        "failing_files": [
            {
                "relative_path": MART,
                "file_kind": "sql_model",
                "content": "{{ config(materialized='table') }}\n"
                "select acct_id, IIF(acct_id > 0, 1, 0) as o_delta\n"
                "from {{ ref('stg_fin__src') }}\n",
            }
        ],
        "diagnostics": [
            {
                "code": "INF-VAL-001",
                "severity": "ERROR",
                "target_path": MART,
                "message": "Untranslated Informatica function IIF in rendered SQL.",
            }
        ],
        "pruned_ir": {},
    }
    messages = _assemble_messages(
        load_prompt_pack("fix_dbt_errors.yml"),
        system_vars={
            "target_dialect": "postgres",
            "schema_freeze": "true",
            "attempt": 1,
            "max_fix_attempts": 1,
        },
        user_payload=json.dumps(payload, indent=2),
    )
    return _call_gateway(caller, messages, settings.model, "record/fix")


def _failed_call(result: Any) -> bool:
    if isinstance(result, ConversionDiagnostic):
        return result.code == "INF-SEC-004"
    return any(d.code == "INF-SEC-004" for d in getattr(result, "diagnostics", []))


SCENARIOS: dict[str, Scenario] = {
    s.name: s
    for s in (
        Scenario(
            "convert",
            "convert prompt pack for m_fin_delta, with its fix loop",
            _convert,
            _failed_call,
        ),
        Scenario("fix", "fix_dbt_errors prompt with one validation error", _fix, _failed_call),
        Scenario(
            "rejected",
            f"request for the unknown model '{UNKNOWN_MODEL}'",
            lambda s: _convert(s, UNKNOWN_MODEL),
            _failed_call,
            expect_error=True,
        ),
    )
}
