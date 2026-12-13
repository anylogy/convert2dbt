from __future__ import annotations

from pathlib import Path

import pytest
import toon_format

from inf2dbt.cli import main
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml, write_ir_directory
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import (
    load_proposals,
    plan_corpus_hierarchies,
    plan_workflow_hierarchy,
    render_proposal_markdown_tree,
    write_proposal_yaml,
)
from inf2dbt.state.ledger import StateLedger


def test_propose_employees_hierarchy_and_overrides(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    proposals = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)
    assert len(proposals) == 1
    prop = proposals[0]
    assert prop.workflow_name == "wf_m_employees_load"
    assert prop.cosmos_dag_path == Path("airflow/dags/dag_wf_m_employees_load.py")
    assert prop.offload_tasks == []
    assert [s.name for s in prop.selectors] == ["wf_m_employees_load"]

    layers_by_name = {m.model_name: m.layer for m in prop.models}
    assert layers_by_name == {
        "stg_hr__employees": "staging",
        "int_employees_load__enriched": "intermediate",
        "dim_party": "marts",
        "dim_departments": "marts",
    }

    ov = OverridesConfig(
        model_name_overrides={"dim_party": "mart_dim_party"},
        materialization_overrides={"mart_dim_party": "incremental"},
    )
    prop_ov = plan_corpus_hierarchies(corpus.mappings, corpus.workflows, overrides=ov)[0]
    mart = next(m for m in prop_ov.models if m.model_name == "mart_dim_party")
    assert mart.materialization == "incremental"

    saved = write_proposal_yaml(prop, tmp_path / "proposals")
    reloaded = load_proposals(saved)
    assert reloaded[0].model_dump() == prop.model_dump()

    md = render_proposal_markdown_tree(prop)
    assert "### Proposed File Tree" in md
    assert "dag_wf_m_employees_load.py" in md
    assert "stg_hr__employees" in md


def test_propose_detects_scd2_snapshot_and_offload_tasks() -> None:
    scd2_mapping = MappingIR(
        source_file="scd2.xml",
        source_sha256="a" * 64,
        folder_name="CRM",
        mapping_name="m_dim_customer_scd2",
        nodes=[
            NodeIR(
                instance_name="SRC_CUST",
                transformation_name="SRC_CUST",
                node_type="Source Definition",
                attributes={"database_type": "Oracle", "dbdname": "CRM_SRC"},
            ),
            NodeIR(
                instance_name="lkp_dim_customer",
                transformation_name="lkp_dim_customer",
                node_type="Lookup Procedure",
                attributes={"Lookup table name": "DIM_CUSTOMER"},
            ),
            NodeIR(
                instance_name="upd_cust",
                transformation_name="upd_cust",
                node_type="Update Strategy",
            ),
            NodeIR(
                instance_name="DIM_CUSTOMER",
                transformation_name="DIM_CUSTOMER",
                node_type="Target Definition",
                ports=[
                    PortIR(
                        name="CUST_KEY",
                        datatype="integer",
                        port_type="INPUT",
                        key_type="PRIMARY KEY",
                    ),
                    PortIR(name="EFF_START_DATE", datatype="date/time", port_type="INPUT"),
                    PortIR(name="EFF_END_DATE", datatype="date/time", port_type="INPUT"),
                    PortIR(name="IS_CURRENT", datatype="string", port_type="INPUT"),
                ],
            ),
        ],
    )
    prop = plan_workflow_hierarchy(
        None,
        [scd2_mapping],
        {},
        workflow_name_fallback="wf_crm_scd2",
    )
    layers = {m.layer for m in prop.models}
    assert "snapshots" in layers
    assert any(m.model_name == "snp_dim_customer" for m in prop.models)


def test_cli_propose_toon_md_and_sqlite_ledger(
    employees_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    write_ir_directory(ir_dir, corpus.mappings, corpus.workflows)

    rc = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--workflow",
            "wf_m_employees_load",
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    decoded = toon_format.decode(out)
    assert decoded["workflow"] == "wf_m_employees_load"
    assert decoded["cosmos_dag"] == "airflow/dags/dag_wf_m_employees_load.py"
    assert len(decoded["proposed_models"]) == 4

    rc_md = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--workflow",
            "wf_m_employees_load",
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
            "--format",
            "md",
        ]
    )
    assert rc_md == 0
    md_out = capsys.readouterr().out
    assert "## Hierarchy Proposal: `wf_m_employees_load`" in md_out
    assert "selectors.yml" in md_out

    with StateLedger(state_db) as ledger:
        rows = ledger.list_proposals()
        assert len(rows) >= 1
        assert rows[0]["workflow_name"] == "wf_m_employees_load"
        assert rows[0]["approval_status"] == "PROPOSED"
