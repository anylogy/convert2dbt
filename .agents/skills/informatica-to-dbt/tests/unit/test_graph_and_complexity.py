from __future__ import annotations

from pathlib import Path

from inf2dbt.analyze.complexity import assess_corpus, assess_mapping, count_function_calls
from inf2dbt.analyze.graph import MappingGraph, detect_stateful_local_variables
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR


def _base_mapping(name: str, nodes: list[NodeIR], **kwargs: object) -> MappingIR:
    return MappingIR(
        source_file="synthetic.xml",
        source_sha256="0" * 64,
        folder_name="TEST",
        mapping_name=name,
        nodes=nodes,
        **kwargs,
    )


def test_employees_fixture_graph_and_complexity(employees_xml_path: Path) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    mapping = corpus.mappings[0]

    graph = MappingGraph.from_mapping(mapping)
    order, has_cycle = graph.topological_order()
    assert has_cycle is False
    assert order.index("Employees") < order.index("SQ_Employees")
    assert order.index("SQ_Employees") < order.index("Exp_employee_attr")
    assert order.index("SQ_Employees") < order.index("filter_active_dept")
    assert order.index("filter_active_dept") < order.index("filter_2")
    assert order.index("filter_2") < order.index("AGGTRANS")
    assert order.index("AGGTRANS") < order.index("exp_finalize")
    assert order.index("exp_finalize") < order.index("dim_departments_INS")
    assert order.index("Exp_employee_attr") < order.index("Exp_2")
    assert order.index("Exp_2") < order.index("dim_party")
    assert "SQ_Employees" in graph.fan_out_nodes()
    assert ("SQ_Employees", "hired_date") in graph.port_upstream[("dim_party", "dated_hired")]

    assert detect_stateful_local_variables(mapping) == []

    assessment, diags = assess_mapping(mapping)
    assert assessment.complexity == "MEDIUM"
    assert assessment.route == "DETERMINISTIC"
    assert assessment.triggers == ["MULTI_TARGET"]
    assert assessment.metrics.source_count == 1
    assert assessment.metrics.target_count == 2
    assert assessment.metrics.transformation_count == 7
    assert assessment.metrics.function_call_count == 4
    assert assessment.token_estimate > 0
    assert diags == []


def test_count_function_calls_ignores_keywords_and_strings() -> None:
    expr = "IIF(ISNULL(a) AND b IN (1, 2), 'SUBSTR(ignored)', UPPER(TRIM(a)))"
    assert count_function_calls(expr) == 4


def test_stateful_local_variable_detection() -> None:
    mapping = _base_mapping(
        "m_stateful",
        nodes=[
            NodeIR(
                instance_name="exp_running",
                transformation_name="exp_running",
                node_type="Expression",
                ports=[
                    PortIR(name="amount", datatype="decimal", port_type="INPUT"),
                    PortIR(
                        name="v_diff",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount - v_prev_amount",
                    ),
                    PortIR(
                        name="v_prev_amount",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount",
                    ),
                    PortIR(
                        name="v_counter",
                        datatype="integer",
                        port_type="LOCAL VARIABLE",
                        expression="v_counter + 1",
                    ),
                ],
            )
        ],
    )
    stateful = detect_stateful_local_variables(mapping)
    assert stateful == [("exp_running", "v_diff"), ("exp_running", "v_counter")]

    assessment, diags = assess_mapping(mapping)
    assert assessment.complexity == "HIGH"
    assert assessment.route == "HYBRID_LLM"
    assert "STATEFUL_LOCAL_VARIABLE" in assessment.triggers
    assert any(d.code == "INF-GEN-003" for d in diags)


def test_routing_matrix_tiers_and_diagnostics() -> None:
    m_low = _base_mapping(
        "m_low",
        nodes=[
            NodeIR(instance_name="S", transformation_name="S", node_type="Source Definition"),
            NodeIR(instance_name="SQ", transformation_name="SQ", node_type="Source Qualifier"),
            NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
        ],
        activity_status="ACTIVE",
    )

    m_high = _base_mapping(
        "m_scd2",
        nodes=[
            NodeIR(instance_name="S", transformation_name="S", node_type="Source Definition"),
            NodeIR(
                instance_name="LKP_CUST",
                transformation_name="LKP_CUST",
                node_type="Lookup Procedure",
                attributes={
                    "Dynamic Lookup Cache": "YES",
                    "Lookup policy on multiple match": "Use Any Value",
                },
            ),
            NodeIR(
                instance_name="UPD_CUST",
                transformation_name="UPD_CUST",
                node_type="Update Strategy",
            ),
            NodeIR(
                instance_name="SEQ_SHARED",
                transformation_name="SEQ_SHARED",
                node_type="Sequence",
                reusable=True,
            ),
            NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
        ],
        activity_status="ACTIVE",
    )

    m_offload = _base_mapping(
        "m_cdr_fixed",
        nodes=[
            NodeIR(
                instance_name="PAY_VSAM",
                transformation_name="PAY_VSAM",
                node_type="Source Definition",
                attributes={"database_type": "VSAM", "flatfile_delimited": "NO"},
            ),
            NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
        ],
        activity_status="ACTIVE",
    )

    m_manual = _base_mapping(
        "m_java",
        nodes=[
            NodeIR(instance_name="S", transformation_name="S", node_type="Source Definition"),
            NodeIR(
                instance_name="JTX_CALC",
                transformation_name="JTX_CALC",
                node_type="Java Transformation",
            ),
            NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
        ],
        activity_status="ACTIVE",
    )

    m_dormant = _base_mapping(
        "m_dormant",
        nodes=[
            NodeIR(instance_name="S1", transformation_name="S1", node_type="Source Definition"),
            NodeIR(instance_name="S2", transformation_name="S2", node_type="Source Definition"),
            NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
        ],
        activity_status="DORMANT",
        execution_count_12m=0,
    )

    assessments, diags = assess_corpus(
        [m_low, m_high, m_offload, m_manual, m_dormant],
        max_tokens=16000,
    )
    by_name = {a.mapping_name: a for a in assessments}

    assert by_name["m_low"].complexity == "LOW"
    assert by_name["m_low"].route == "DETERMINISTIC"
    assert by_name["m_low"].triggers == []

    assert by_name["m_scd2"].complexity == "VERY_HIGH"
    assert by_name["m_scd2"].route == "HYBRID_LLM"
    assert "UPDATE_STRATEGY" in by_name["m_scd2"].triggers
    assert "DYNAMIC_LOOKUP" in by_name["m_scd2"].triggers
    assert "MULTI_MATCH_ANY_VALUE" in by_name["m_scd2"].triggers
    assert "SHARED_SEQUENCE_GENERATOR" in by_name["m_scd2"].triggers

    assert by_name["m_cdr_fixed"].complexity == "VERY_HIGH"
    assert by_name["m_cdr_fixed"].route == "OFFLOAD_ETL"
    assert "FIXED_WIDTH_FLAT_FILE" in by_name["m_cdr_fixed"].triggers

    assert by_name["m_java"].complexity == "VERY_HIGH"
    assert by_name["m_java"].route == "MANUAL_REDESIGN"
    assert "JAVA_TRANSFORMATION" in by_name["m_java"].triggers

    assert by_name["m_dormant"].complexity == "MEDIUM"
    assert by_name["m_dormant"].route == "SKIP_DORMANT"
    assert by_name["m_dormant"].triggers == ["ZERO_RUNS_12M"]

    diag_codes = {d.code for d in diags}
    assert {"INF-GEN-004", "INF-GEN-005", "INF-ANA-003", "INF-GEN-001"}.issubset(diag_codes)


def test_token_budget_exceeded_emits_inf_ana_001(employees_xml_path: Path) -> None:
    mapping = split_powermart_xml(load_powermart_xml(employees_xml_path)).mappings[0]
    assessment, diags = assess_mapping(mapping, max_tokens=100)
    assert assessment.exceeds_token_budget is True
    assert any(d.code == "INF-ANA-001" for d in diags)


def test_hhs_real_world_fixtures_coverage(fixtures_dir: Path) -> None:
    hhs_files = sorted(fixtures_dir.glob("hhs_*.xml"))
    if not hhs_files:
        return

    bundles = [split_powermart_xml(load_powermart_xml(p)) for p in hhs_files]
    corpus = normalize_bundles(bundles)
    assert len(corpus.workflows) == 6
    assert len(corpus.mappings) == 65
    assert len(corpus.mapplets) == 1
    assert any(m.reused_mapplets for m in corpus.mappings)

    assessments, diags = assess_corpus(corpus.mappings)
    all_triggers = {t for a in assessments for t in a.triggers}
    all_diag_codes = {d.code for d in diags}
    routes = {a.route for a in assessments}

    assert "MULTI_MATCH_ANY_VALUE" in all_triggers
    assert "UNCONNECTED_LOOKUP" in all_triggers
    assert "SHARED_SEQUENCE_GENERATOR" in all_triggers
    assert "UPDATE_STRATEGY" in all_triggers
    assert "STATEFUL_LOCAL_VARIABLE" in all_triggers
    assert "OFFLOAD_ETL" in routes
    assert {"INF-ANA-003", "INF-GEN-003", "INF-GEN-004", "INF-GEN-005"}.issubset(all_diag_codes)

