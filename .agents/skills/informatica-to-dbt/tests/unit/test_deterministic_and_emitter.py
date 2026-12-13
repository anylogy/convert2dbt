from __future__ import annotations

import ast
from pathlib import Path

import sqlglot

from inf2dbt.convert.cosmos_emitter import emit_cosmos_dag
from inf2dbt.convert.dbt_emitter import attach_provenance_header, write_emitted_files
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import strip_jinja_for_sqlglot
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
)
from inf2dbt.models.proposal import ProposedModel
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy


def test_joiner_master_outer_vs_detail_outer_polarity() -> None:
    def _build_joiner_mapping(join_type: str) -> MappingIR:
        return MappingIR(
            source_file="jnr.xml",
            source_sha256="b" * 64,
            folder_name="F",
            mapping_name="m_jnr",
            nodes=[
                NodeIR(
                    instance_name="SRC_M",
                    transformation_name="SRC_M",
                    node_type="Source Definition",
                    ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
                ),
                NodeIR(
                    instance_name="SRC_D",
                    transformation_name="SRC_D",
                    node_type="Source Definition",
                    ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ_M",
                    transformation_name="SQ_M",
                    node_type="Source Qualifier",
                    associated_sources=["SRC_M"],
                    ports=[PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ_D",
                    transformation_name="SQ_D",
                    node_type="Source Qualifier",
                    associated_sources=["SRC_D"],
                    ports=[PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="JNR_1",
                    transformation_name="JNR_1",
                    node_type="Joiner",
                    attributes={"Join Type": join_type, "Join Condition": "M_ID = D_ID"},
                    ports=[
                        PortIR(
                            name="M_ID",
                            datatype="integer",
                            port_type="INPUT/OUTPUT",
                            raw_port_type="INPUT/OUTPUT/MASTER",
                        ),
                        PortIR(name="D_ID", datatype="integer", port_type="INPUT/OUTPUT"),
                    ],
                ),
                NodeIR(
                    instance_name="TGT",
                    transformation_name="TGT",
                    node_type="Target Definition",
                    ports=[PortIR(name="OUT_ID", datatype="integer", port_type="INPUT")],
                ),
            ],
            connectors=[
                ConnectorIR(
                    from_instance="SRC_M", from_field="ID", to_instance="SQ_M", to_field="ID"
                ),
                ConnectorIR(
                    from_instance="SRC_D", from_field="ID", to_instance="SQ_D", to_field="ID"
                ),
                ConnectorIR(
                    from_instance="SQ_M", from_field="ID", to_instance="JNR_1", to_field="M_ID"
                ),
                ConnectorIR(
                    from_instance="SQ_D", from_field="ID", to_instance="JNR_1", to_field="D_ID"
                ),
                ConnectorIR(
                    from_instance="JNR_1", from_field="D_ID", to_instance="TGT", to_field="OUT_ID"
                ),
            ],
        )

    engine = DeterministicConversionEngine()
    cfg = ProjectConfig(target_dialect="postgres", schema_freeze=True)

    m_mo = _build_joiner_mapping("Master Outer Join")
    p_mo = plan_workflow_hierarchy(None, [m_mo], {}, workflow_name_fallback="wf_jnr")
    res_mo = engine.convert(m_mo, p_mo, "postgres", cfg)
    mart_mo = next(f for f in res_mo.files if f.relative_path.name == "tgt.sql")
    assert "from sq_d d\n    left join sq_m m" in mart_mo.content.lower()
    sqlglot.parse_one(strip_jinja_for_sqlglot(mart_mo.content), read="postgres")

    m_do = _build_joiner_mapping("Detail Outer Join")
    p_do = plan_workflow_hierarchy(None, [m_do], {}, workflow_name_fallback="wf_jnr")
    res_do = engine.convert(m_do, p_do, "postgres", cfg)
    mart_do = next(f for f in res_do.files if f.relative_path.name == "tgt.sql")
    assert "from sq_m m\n    left join sq_d d" in mart_do.content.lower()
    sqlglot.parse_one(strip_jinja_for_sqlglot(mart_do.content), read="postgres")


def test_router_default1_aggregator_inf_gen_002_and_sequence_inf_gen_005() -> None:
    mapping = MappingIR(
        source_file="tier1.xml",
        source_sha256="c" * 64,
        folder_name="F",
        mapping_name="m_tier1",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    PortIR(name="DEPT", datatype="string", port_type="OUTPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="OUTPUT"),
                    PortIR(name="AMT", datatype="decimal", port_type="OUTPUT"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    PortIR(name="DEPT", datatype="string", port_type="INPUT/OUTPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT/OUTPUT"),
                    PortIR(name="AMT", datatype="decimal", port_type="INPUT/OUTPUT"),
                ],
            ),
            NodeIR(
                instance_name="RTR",
                transformation_name="RTR",
                node_type="Router",
                attributes={"group_expression:BIG": "AMT > 100"},
                ports=[
                    PortIR(name="DEPT", datatype="string", port_type="INPUT", group_name="INPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT", group_name="INPUT"),
                    PortIR(name="AMT", datatype="decimal", port_type="INPUT", group_name="INPUT"),
                    PortIR(
                        name="DEPT1", datatype="string", port_type="OUTPUT", group_name="DEFAULT1"
                    ),
                    PortIR(
                        name="NOTE1", datatype="string", port_type="OUTPUT", group_name="DEFAULT1"
                    ),
                    PortIR(
                        name="AMT1", datatype="decimal", port_type="OUTPUT", group_name="DEFAULT1"
                    ),
                ],
            ),
            NodeIR(
                instance_name="AGG",
                transformation_name="AGG",
                node_type="Aggregator",
                ports=[
                    PortIR(
                        name="DEPT",
                        datatype="string",
                        port_type="INPUT/OUTPUT",
                        expression_type="GROUPBY",
                    ),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT/OUTPUT"),
                    PortIR(
                        name="TOT_AMT",
                        datatype="decimal",
                        port_type="OUTPUT",
                        expression="SUM(AMT)",
                    ),
                ],
            ),
            NodeIR(
                instance_name="SEQ_SHARED",
                transformation_name="SEQ_SHARED",
                node_type="Sequence",
                reusable=True,
                ports=[PortIR(name="NEXTVAL", datatype="bigint", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    PortIR(
                        name="SK_ID", datatype="bigint", port_type="INPUT", key_type="PRIMARY KEY"
                    ),
                    PortIR(name="DEPT", datatype="string", port_type="INPUT", nullable="NOTNULL"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT"),
                    PortIR(name="TOT_AMT", datatype="decimal", port_type="INPUT"),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="DEPT", to_instance="SQ", to_field="DEPT"),
            ConnectorIR(from_instance="SRC", from_field="NOTE", to_instance="SQ", to_field="NOTE"),
            ConnectorIR(from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"),
            ConnectorIR(from_instance="SQ", from_field="DEPT", to_instance="RTR", to_field="DEPT"),
            ConnectorIR(from_instance="SQ", from_field="NOTE", to_instance="RTR", to_field="NOTE"),
            ConnectorIR(from_instance="SQ", from_field="AMT", to_instance="RTR", to_field="AMT"),
            ConnectorIR(
                from_instance="RTR", from_field="DEPT1", to_instance="AGG", to_field="DEPT"
            ),
            ConnectorIR(
                from_instance="RTR", from_field="NOTE1", to_instance="AGG", to_field="NOTE"
            ),
            ConnectorIR(from_instance="RTR", from_field="AMT1", to_instance="AGG", to_field="AMT"),
            ConnectorIR(
                from_instance="SEQ_SHARED",
                from_field="NEXTVAL",
                to_instance="TGT",
                to_field="SK_ID",
            ),
            ConnectorIR(from_instance="AGG", from_field="DEPT", to_instance="TGT", to_field="DEPT"),
            ConnectorIR(from_instance="AGG", from_field="NOTE", to_instance="TGT", to_field="NOTE"),
            ConnectorIR(
                from_instance="AGG", from_field="TOT_AMT", to_instance="TGT", to_field="TOT_AMT"
            ),
        ],
    )

    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_t1")
    res = DeterministicConversionEngine().convert(mapping, prop, "postgres", ProjectConfig())
    diag_codes = {d.code for d in res.diagnostics}
    assert "INF-GEN-002" in diag_codes
    assert "INF-GEN-006" in diag_codes
    assert res.status == "PARTIAL"

    mart = next(f for f in res.files if f.relative_path.name == "tgt.sql")
    assert "not (coalesce(amt > 100, false))" in mart.content.lower()
    assert "row_number()" not in mart.content.lower()
    sqlglot.parse_one(strip_jinja_for_sqlglot(mart.content), read="postgres")


def test_dbt_emitter_preserves_human_edits_unless_forced(tmp_path: Path) -> None:
    rel = Path("models/marts/demo/dim_x.sql")
    v1 = attach_provenance_header(rel, "select 1 as id\n", folder="F", workflow="wf_x")
    v2 = attach_provenance_header(rel, "select 2 as id\n", folder="F", workflow="wf_x")

    s1 = write_emitted_files(
        tmp_path, [EmittedFile(relative_path=rel, content=v1, file_kind="sql_model")]
    )
    assert len(s1.written) == 1

    s2 = write_emitted_files(
        tmp_path, [EmittedFile(relative_path=rel, content=v1, file_kind="sql_model")]
    )
    assert len(s2.unchanged) == 1

    target = tmp_path / rel
    target.write_text(v1 + "-- human engineer edit\n", encoding="utf-8")
    s3 = write_emitted_files(
        tmp_path, [EmittedFile(relative_path=rel, content=v2, file_kind="sql_model")]
    )
    assert len(s3.skipped_human_edits) == 1
    assert "-- human engineer edit" in target.read_text(encoding="utf-8")

    s4 = write_emitted_files(
        tmp_path,
        [EmittedFile(relative_path=rel, content=v2, file_kind="sql_model")],
        force=True,
    )
    assert len(s4.written) == 1
    assert "select 2 as id" in target.read_text(encoding="utf-8")


def _mart(name: str, mapping: str) -> ProposedModel:
    return ProposedModel(
        model_name=name,
        layer="marts",
        relative_path=Path("models") / "marts" / f"{name}.sql",
        materialization="table",
        source_mapping=mapping,
    )


def test_cosmos_emitter_pure_and_mixed_dags_ast_valid() -> None:
    pure_wf = WorkflowIR(
        source_file="wf.xml",
        source_sha256="d" * 64,
        folder_name="HR",
        workflow_name="wf_pure",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(instance_name="s_m_pure", task_type="Session", mapping_name="m_pure"),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task="s_m_pure")],
    )
    prop_pure = plan_workflow_hierarchy(pure_wf, [], {})
    prop_pure = prop_pure.model_copy(update={"models": [_mart("pure_tbl", "m_pure")]})
    dag_pure = emit_cosmos_dag(prop_pure, pure_wf)
    ast.parse(dag_pure.content)
    assert "DbtDag(" in dag_pure.content
    assert "ExecutionMode.LOCAL" in dag_pure.content
    assert "LoadMode.DBT_MANIFEST" in dag_pure.content
    assert "schedule=None" in dag_pure.content

    mixed_wf = WorkflowIR(
        source_file="wf_mix.xml",
        source_sha256="e" * 64,
        folder_name="FIN",
        workflow_name="wf_mixed",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(instance_name="s_load", task_type="Session", mapping_name="m_load"),
            WorkflowTaskIR(
                instance_name="cmd_archive",
                task_type="Command",
                attributes={"command:c1": "echo done"},
            ),
            WorkflowTaskIR(instance_name="email_done", task_type="Email"),
        ],
        links=[
            WorkflowLinkIR(
                from_task="s_load", to_task="cmd_archive", condition="$s_load.Status = Succeeded"
            ),
            WorkflowLinkIR(from_task="cmd_archive", to_task="email_done"),
        ],
    )
    prop_mixed = plan_workflow_hierarchy(mixed_wf, [], {})
    prop_mixed = prop_mixed.model_copy(update={"models": [_mart("load_tbl", "m_load")]})
    dag_mixed = emit_cosmos_dag(prop_mixed, mixed_wf)
    ast.parse(dag_mixed.content)
    assert "DbtTaskGroup(" in dag_mixed.content
    assert "s_load >> cmd_archive" in dag_mixed.content
    assert "cmd_archive >> email_done" in dag_mixed.content
