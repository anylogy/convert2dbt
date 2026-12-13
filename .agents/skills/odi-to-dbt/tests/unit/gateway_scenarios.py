from __future__ import annotations

from typing import Any

from gateway_record import GatewaySettings, Scenario

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.llm_engine import HybridLlmEngine
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

SKILL = "odi-to-dbt"
UNKNOWN_MODEL = "odi2dbt-record-unknown-model"
MART = "models/marts/demo/dim_orders.sql"


def scenario_mapping() -> MappingIR:
    return MappingIR(
        source_file="record.xml",
        source_sha256="d" * 64,
        folder_name="DEMO",
        mapping_name="MAP_ORDERS",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="ORDERS",
                attributes=[
                    AttributeIR(attr_id="s1", name="ORDER_ID", datatype="NUMBER"),
                    AttributeIR(attr_id="s2", name="CUSTOMER_EMAIL", datatype="VARCHAR2"),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="TGT_ORDERS",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_ORDERS",
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM", name="IKM SQL Control Append", options={"TRUNCATE": "true"}
                    )
                ],
                attributes=[
                    AttributeIR(attr_id="t1", name="ORDER_ID", datatype="NUMBER", is_pk=True),
                    AttributeIR(
                        attr_id="t2",
                        name="CUSTOMER_EMAIL",
                        datatype="VARCHAR2",
                        expression="COALESCE(CUSTOMER_EMAIL, 'fallback@corp.example')",
                    ),
                ],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="O", to_comp="TGT_ORDERS", to_cp="I")
        ],
    )


def _engine(settings: GatewaySettings, model: str | None = None) -> HybridLlmEngine:
    return HybridLlmEngine(
        base_url=settings.base_url,
        api_key=settings.api_key,
        model=model or settings.model,
        allowed_hosts=settings.allowed_hosts,
        ca_bundle=settings.ca_bundle,
        timeout=settings.timeout,
    )


def _config() -> ProjectConfig:
    return ProjectConfig(target_dialect="duckdb")


def _convert(settings: GatewaySettings, model: str | None = None) -> Any:
    m = scenario_mapping()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    return _engine(settings, model).convert(m, prop, _config())


def _fix(settings: GatewaySettings) -> Any:
    m = scenario_mapping()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    draft = DeterministicOdiEngine().convert(m, prop, _config())
    error = ConversionDiagnostic.from_code(
        "ODI-VAL-001",
        source_artifact=m.artifact_id,
        target_path=MART,
        message=f"Oracle 19c does not provide an MD5() SQL function (ORA-00904) in '{MART}'.",
    )
    return _engine(settings).fix(m, draft, [error], _config())


def _failed_call(result: Any) -> bool:
    return any(
        d.code == "ODI-SEC-007" and d.message.startswith("LLM gateway request failed")
        for d in result.diagnostics
    )


SCENARIOS: dict[str, Scenario] = {
    s.name: s
    for s in (
        Scenario("convert", "convert_hybrid prompt for MAP_ORDERS", _convert, _failed_call),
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
