from __future__ import annotations

from pathlib import Path

from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
)
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.models.ir import AttributeIR, ComponentIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal


def test_propose_scd2_snapshot_and_offload_taskgroup() -> None:
    m = MappingIR(
        source_file="scd2.xml",
        source_sha256="a" * 64,
        folder_name="DW_SALES",
        mapping_name="MAP_LOAD_CUST_SCD2",
        components=[
            ComponentIR(
                comp_id="1",
                name="CUST_CSV",
                comp_type="FILE",
                role="SOURCE",
                model_name="RAW_FILES",
                table_name="CUST_CSV",
                attributes=[
                    AttributeIR(attr_id="a1", name="CUST_ID", datatype="NUMBER"),
                    AttributeIR(attr_id="a2", name="CUST_NAME", datatype="VARCHAR2"),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM_CUSTOMER",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUSTOMER",
                attributes=[
                    AttributeIR(attr_id="t1", name="CUST_ID", datatype="NUMBER", is_pk=True, scd_behavior="NATURAL_KEY"),
                    AttributeIR(attr_id="t2", name="CUST_NAME", datatype="VARCHAR2", scd_behavior="ADD_ROW_ON_CHANGE"),
                ],
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Slowly Changing Dimension",
                        integration_type="SLOWLY_CHANGING_DIMENSION",
                    )
                ],
            ),
        ],
    )
    prop = build_hierarchy_proposal(m, target_dialect="oracle")
    assert len(prop.snapshots) == 1
    assert prop.snapshots[0].snapshot_name == "snp_dim_customer"
    assert prop.snapshots[0].unique_key == ["CUST_ID"]
    assert prop.snapshots[0].check_cols == ["CUST_NAME"]
    assert len(prop.offload_tasks) == 1
    assert prop.offload_tasks[0].engine == "dlt"
    assert prop.cosmos_dag_kind == "DbtTaskGroup"

    scaffold = build_dbt_project_scaffold_files(prop, packages_mode="local")
    pkg_file = next(f for f in scaffold if f.relative_path == Path("packages.yml"))
    assert "local: vendor/dbt_packages/dbt_utils" in pkg_file.content


def test_emit_files_protects_human_edits_unless_force(tmp_path: Path) -> None:
    gf = GeneratedFile(
        relative_path=Path("models/marts/demo/dim_x.sql"),
        content="-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\nselect 1 as id\n",
        file_kind="sql_model",
    )
    s1 = emit_files(tmp_path, [gf])
    assert len(s1.files_written) == 1

    s2 = emit_files(tmp_path, [gf])
    assert len(s2.files_unchanged) == 1
    assert len(s2.files_written) == 0

    dest = tmp_path / "models/marts/demo/dim_x.sql"
    dest.write_text(dest.read_text() + "-- manual fix\n", encoding="utf-8")
    gf_new = GeneratedFile(
        relative_path=Path("models/marts/demo/dim_x.sql"),
        content="-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\nselect 2 as id\n",
        file_kind="sql_model",
    )
    s3 = emit_files(tmp_path, [gf_new], force=False)
    assert len(s3.files_skipped_human_edit) == 1
    assert "manual fix" in dest.read_text()

    s4 = emit_files(tmp_path, [gf_new], force=True)
    assert len(s4.files_written) == 1
    assert "select 2 as id" in dest.read_text()


def test_emit_files_blocks_path_traversal_and_symlink_escape(tmp_path: Path) -> None:
    root = tmp_path / "dbt_out"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "escape_link").symlink_to(outside)

    bad_files = [
        GeneratedFile(relative_path=Path("../pwned.sql"), content="select 1", file_kind="sql_model"),
        GeneratedFile(relative_path=Path("/tmp/abs_pwned.sql"), content="select 1", file_kind="sql_model"),
        GeneratedFile(relative_path=Path("escape_link/sym_pwned.sql"), content="select 1", file_kind="sql_model"),
    ]
    summary = emit_files(root, bad_files, source_artifact="DW/EVIL")
    assert summary.files_written == []
    assert [d.code for d in summary.diagnostics] == ["ODI-SEC-003", "ODI-SEC-003", "ODI-SEC-003"]
    assert not (tmp_path / "pwned.sql").exists()
    assert not (outside / "sym_pwned.sql").exists()
