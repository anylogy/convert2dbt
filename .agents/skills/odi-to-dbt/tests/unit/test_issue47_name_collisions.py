from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest
import yaml
from signing_helpers import cli_approve, sign_proposal

import odi2dbt.cli as odi_cli
from odi2dbt.cli import _safe_filename, main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.dbt_emitter import build_dbt_project_scaffold_files, emit_files
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.core.approval import write_proposal_guarded
from odi2dbt.core.naming import NameCollisionError, NameRegistry, stable_stem
from odi2dbt.ingest.normalizer import (
    NormalizedCorpus,
    normalize_document,
    plan_ir_paths,
    safe_ir_filename,
    write_corpus_manifest,
    write_ir_json,
)
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
)
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import (
    build_hierarchy_proposal,
    build_pkg_by_map,
    package_mapping_key,
    proposal_filename,
)
from odi2dbt.state.ledger import StateLedger
from odi2dbt.validate.dbt_validator import DbtValidationReport

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true"},
)


def _make_mapping(
    name: str,
    *,
    folder: str = "SALES",
    target_table: str = "DIM_CUST",
    source_table: str = "SRC_CUST",
    package_name: str | None = None,
    global_id: str | None = None,
    sha_char: str = "a",
) -> MappingIR:
    return MappingIR(
        source_file=f"{folder}_{name}.xml",
        source_sha256=sha_char * 64,
        folder_name=folder,
        package_name=package_name,
        mapping_name=name,
        global_id=global_id,
        components=[
            ComponentIR(
                comp_id="1",
                name=source_table,
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name=source_table,
                attributes=[
                    AttributeIR(attr_id="a1", name="ID", datatype="NUMBER", length=10, is_pk=True),
                    AttributeIR(attr_id="a2", name="VAL", datatype="VARCHAR2", length=50),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name=target_table,
                comp_type="DATASTORE",
                role="TARGET",
                model_name=folder,
                table_name=target_table,
                attributes=[
                    AttributeIR(
                        attr_id="t1",
                        name="ID",
                        datatype="NUMBER",
                        length=10,
                        is_pk=True,
                        expression=f"{source_table}.ID",
                    ),
                    AttributeIR(
                        attr_id="t2",
                        name="VAL",
                        datatype="VARCHAR2",
                        length=50,
                        expression=f"{source_table}.VAL",
                    ),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp=source_table, from_cp="O", to_comp=target_table, to_cp="I")
        ],
    )


def _make_package(
    package_name: str,
    *,
    folder: str,
    mapping_name: str,
    aux_step_name: str,
    global_id: str | None = None,
) -> PackageIR:
    steps = [
        PackageStepIR(
            step_id="1",
            name=aux_step_name,
            step_type="VARIABLE",
            ok_next_step="2",
            properties={"StepType": "VR"},
        ),
        PackageStepIR(
            step_id="2",
            name=mapping_name,
            step_type="MAPPING",
            mapping_name=mapping_name,
        ),
    ]
    return PackageIR(
        source_file=f"{folder}_{package_name}.xml",
        source_sha256="b" * 64,
        folder_name=folder,
        package_name=package_name,
        global_id=global_id,
        mapping_name=mapping_name,
        mapping_folder_name=folder,
        steps=steps,
        aux_steps=[steps[0]],
    )


def _write_ir_corpus(
    base_dir: Path,
    mappings: list[MappingIR],
    packages: list[PackageIR] | None = None,
) -> Path:
    ir_dir = base_dir / "ir"
    (ir_dir / "mappings").mkdir(parents=True, exist_ok=True)
    (ir_dir / "packages").mkdir(parents=True, exist_ok=True)
    map_files: list[str] = []
    for m in mappings:
        fname = safe_ir_filename(
            m.folder_name or m.project_name or "DEFAULT", m.mapping_name, m.global_id
        )
        write_ir_json(ir_dir / "mappings" / fname, m.model_dump_json(indent=2))
        map_files.append(fname)
    pkg_files: list[str] = []
    for p in packages or []:
        fname = safe_ir_filename(p.folder_name or "DEFAULT", p.package_name, p.global_id)
        write_ir_json(ir_dir / "packages" / fname, p.model_dump_json(indent=2))
        pkg_files.append(fname)
    write_corpus_manifest(
        ir_dir / "manifest.json",
        CorpusManifest(
            run_id="r_test",
            files_parsed=len(mappings),
            mappings=map_files,
            packages=pkg_files,
        ),
    )
    return ir_dir


def _odi_package_xml(
    *,
    folder_name: str | None,
    mapping_name: str,
    package_name: str | None,
    target_table: str,
    source_table: str = "SRC_ORDERS",
    aux_step_name: str | None = None,
    include_pkg_ifolder: bool = True,
) -> bytes:
    folder_xml = ""
    if folder_name:
        folder_xml = f"""
  <Object class="com.sunopsis.dwg.dbobj.SnpFolder">
    <Field name="IFolder" type="com.sunopsis.sql.DbInt">10</Field>
    <Field name="IProject" type="com.sunopsis.sql.DbInt">1</Field>
    <Field name="FolderName" type="java.lang.String"><![CDATA[{folder_name}]]></Field>
  </Object>"""

    pkg_xml = ""
    if package_name:
        pkg_ifolder = (
            '<Field name="IFolder" type="com.sunopsis.sql.DbInt">10</Field>'
            if (folder_name and include_pkg_ifolder)
            else ""
        )
        aux_xml = ""
        if aux_step_name:
            aux_xml = f"""
  <Object class="com.sunopsis.dwg.dbobj.SnpStep">
    <Field name="IStep" type="com.sunopsis.sql.DbInt">101</Field>
    <Field name="IPackage" type="com.sunopsis.sql.DbInt">50</Field>
    <Field name="Nno" type="com.sunopsis.sql.DbInt">1</Field>
    <Field name="StepName" type="java.lang.String"><![CDATA[{aux_step_name}]]></Field>
    <Field name="StepType" type="java.lang.String">VR</Field>
    <Field name="OkNextStep" type="com.sunopsis.sql.DbInt">102</Field>
  </Object>"""
        pkg_xml = f"""
  <Object class="com.sunopsis.dwg.dbobj.SnpPackage">
    <Field name="IPackage" type="com.sunopsis.sql.DbInt">50</Field>
    {pkg_ifolder}
    <Field name="PackName" type="java.lang.String"><![CDATA[{package_name}]]></Field>
  </Object>{aux_xml}
  <Object class="com.sunopsis.dwg.dbobj.SnpStep">
    <Field name="IStep" type="com.sunopsis.sql.DbInt">102</Field>
    <Field name="IPackage" type="com.sunopsis.sql.DbInt">50</Field>
    <Field name="Nno" type="com.sunopsis.sql.DbInt">2</Field>
    <Field name="StepName" type="java.lang.String"><![CDATA[{mapping_name}]]></Field>
    <Field name="StepType" type="java.lang.String">M</Field>
    <Field name="IMapping" type="com.sunopsis.sql.DbInt">20</Field>
  </Object>"""

    map_ifolder = (
        '<Field name="IFolder" type="com.sunopsis.sql.DbInt">10</Field>' if folder_name else ""
    )
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<SunopsisExport>
  <Object class="com.sunopsis.dwg.dbobj.SnpProject">
    <Field name="IProject" type="com.sunopsis.sql.DbInt">1</Field>
    <Field name="ProjectCode" type="java.lang.String">PRJ</Field>
    <Field name="ProjectName" type="java.lang.String">PRJ</Field>
  </Object>{folder_xml}{pkg_xml}
  <Object class="com.sunopsis.dwg.dbobj.SnpMapping">
    <Field name="IMapping" type="com.sunopsis.sql.DbInt">20</Field>
    <Field name="IProject" type="com.sunopsis.sql.DbInt">1</Field>
    {map_ifolder}
    <Field name="Name" type="java.lang.String"><![CDATA[{mapping_name}]]></Field>
    <Field name="IsReusable" type="java.lang.String">N</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpDeploySpec">
    <Field name="IDeploySpec" type="com.sunopsis.sql.DbInt">30</Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt">20</Field>
    <Field name="Name" type="java.lang.String">Physical</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpTrt">
    <Field name="ITrt" type="com.sunopsis.sql.DbInt">900</Field>
    <Field name="TrtName" type="java.lang.String">IKM Oracle Insert</Field>
    <Field name="TrtType" type="java.lang.String">KI</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpUserExit">
    <Field name="IUserExit" type="com.sunopsis.sql.DbInt">901</Field>
    <Field name="ITrt" type="com.sunopsis.sql.DbInt">900</Field>
    <Field name="UeName" type="java.lang.String">TRUNCATE_TARGET_TABLE</Field>
    <Field name="UeType" type="java.lang.String">C</Field>
    <Field name="ShortValue" type="java.lang.String">1</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapComp">
    <Field name="IMapComp" type="com.sunopsis.sql.DbInt">201</Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt">20</Field>
    <Field name="Name" type="java.lang.String"><![CDATA[{source_table}]]></Field>
    <Field name="TypeName" type="java.lang.String">DATASTORE</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapComp">
    <Field name="IMapComp" type="com.sunopsis.sql.DbInt">202</Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt">20</Field>
    <Field name="Name" type="java.lang.String"><![CDATA[{target_table}]]></Field>
    <Field name="TypeName" type="java.lang.String">DATASTORE</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpPhyNode">
    <Field name="IPhyNode" type="com.sunopsis.sql.DbInt">302</Field>
    <Field name="IOwnerDs" type="com.sunopsis.sql.DbInt">30</Field>
    <Field name="IMapComp" type="com.sunopsis.sql.DbInt">202</Field>
    <Field name="ITgtCompKm" type="com.sunopsis.sql.DbInt">900</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapCp">
    <Field name="IMapCp" type="com.sunopsis.sql.DbInt">401</Field>
    <Field name="IOwnerMapComp" type="com.sunopsis.sql.DbInt">201</Field>
    <Field name="Name" type="java.lang.String">OUTPUT1</Field>
    <Field name="Direction" type="java.lang.String">O</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapCp">
    <Field name="IMapCp" type="com.sunopsis.sql.DbInt">402</Field>
    <Field name="IOwnerMapComp" type="com.sunopsis.sql.DbInt">202</Field>
    <Field name="Name" type="java.lang.String">INPUT1</Field>
    <Field name="Direction" type="java.lang.String">I</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapConn">
    <Field name="IMapConn" type="com.sunopsis.sql.DbInt">501</Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt">20</Field>
    <Field name="IStartMapCp" type="com.sunopsis.sql.DbInt">401</Field>
    <Field name="IEndMapCp" type="com.sunopsis.sql.DbInt">402</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapAttr">
    <Field name="IMapAttr" type="com.sunopsis.sql.DbInt">601</Field>
    <Field name="IOwnerMapCp" type="com.sunopsis.sql.DbInt">401</Field>
    <Field name="Name" type="java.lang.String">ID</Field>
    <Field name="SourceDt" type="java.lang.String">NUMBER</Field>
    <Field name="Length" type="com.sunopsis.sql.DbInt">10</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapAttr">
    <Field name="IMapAttr" type="com.sunopsis.sql.DbInt">602</Field>
    <Field name="IOwnerMapCp" type="com.sunopsis.sql.DbInt">402</Field>
    <Field name="Name" type="java.lang.String">ID</Field>
    <Field name="SourceDt" type="java.lang.String">NUMBER</Field>
    <Field name="Length" type="com.sunopsis.sql.DbInt">10</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapExpr">
    <Field name="IMapExpr" type="com.sunopsis.sql.DbInt">701</Field>
    <Field name="IOwnerMapAttr" type="com.sunopsis.sql.DbInt">602</Field>
    <Field name="Txt" type="java.lang.String"><![CDATA[{source_table}.ID]]></Field>
  </Object>
</SunopsisExport>
"""
    return xml.encode("utf-8")


def test_proposal_filename_uses_stable_stem_and_disambiguates_variants() -> None:
    f_dash = proposal_filename("SALES", "Load-Cust")
    f_under = proposal_filename("SALES", "LOAD_CUST")
    assert f_dash == f"{stable_stem('SALES', 'Load-Cust')}.yml"
    assert f_under == f"{stable_stem('SALES', 'LOAD_CUST')}.yml"
    assert f_dash != f_under
    assert f_dash.startswith("sales__load_cust__") and f_dash.endswith(".yml")
    assert f_under.startswith("sales__load_cust__") and f_under.endswith(".yml")

    assert proposal_filename("SALES", "A B") != proposal_filename("SALES", "A_B")
    assert proposal_filename("A_B", "C") != proposal_filename("A", "B_C")
    assert proposal_filename("SALES", "Load-Cust") != proposal_filename("FINANCE", "Load-Cust")
    tr = proposal_filename("İŞ", "ÇALIŞAN")
    assert tr.isascii() and tr.startswith("is__calisan__") and tr.endswith(".yml")


def test_cli_propose_keeps_load_cust_vs_load_cust_and_a_b_vs_a_b_separate(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mappings = [
        _make_mapping("Load-Cust", folder="SALES", target_table="DIM_CUST_1"),
        _make_mapping("LOAD_CUST", folder="SALES", target_table="DIM_CUST_2"),
        _make_mapping("A B", folder="SALES", target_table="DIM_AB_1"),
        _make_mapping("A_B", folder="SALES", target_table="DIM_AB_2"),
        _make_mapping("Load-Cust", folder="FINANCE", target_table="DIM_FIN_CUST"),
    ]
    ir_dir = _write_ir_corpus(tmp_path, mappings)
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    rc = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["proposals_count"] == 5

    yml_files = sorted(prop_dir.glob("*.yml"))
    assert len(yml_files) == 5
    expected_names = {
        proposal_filename("SALES", "Load-Cust"),
        proposal_filename("SALES", "LOAD_CUST"),
        proposal_filename("SALES", "A B"),
        proposal_filename("SALES", "A_B"),
        proposal_filename("FINANCE", "Load-Cust"),
    }
    assert {p.name for p in yml_files} == expected_names

    loaded_artifacts = {HierarchyProposal.from_yaml(p).artifact_id for p in yml_files}
    assert loaded_artifacts == {
        "SALES/Load-Cust",
        "SALES/LOAD_CUST",
        "SALES/A B",
        "SALES/A_B",
        "FINANCE/Load-Cust",
    }
    with StateLedger(state_db) as ledger:
        assert len(ledger.latest_proposals()) == 5


def test_build_pkg_by_map_qualifies_by_folder_and_rejects_same_folder_duplicate() -> None:
    pkg_sales = _make_package(
        "PKG_SALES_LOAD", folder="SALES", mapping_name="MAP_LOAD", aux_step_name="PRE_SALES"
    )
    pkg_fin = _make_package(
        "PKG_FIN_LOAD", folder="FINANCE", mapping_name="MAP_LOAD", aux_step_name="PRE_FIN"
    )
    index = build_pkg_by_map([pkg_sales, pkg_fin])
    assert index[("sales", "map_load")].package_name == "PKG_SALES_LOAD"
    assert index[("finance", "map_load")].package_name == "PKG_FIN_LOAD"

    pkg_sales_same = _make_package(
        "PKG_LOAD", folder="SALES", mapping_name="MAP_LOAD", aux_step_name="PRE_SALES"
    )
    pkg_fin_same = _make_package(
        "PKG_LOAD", folder="FINANCE", mapping_name="MAP_LOAD", aux_step_name="PRE_FIN"
    )
    index_same = build_pkg_by_map([pkg_sales_same, pkg_fin_same])
    assert index_same[("sales", "map_load")].aux_steps[0].name == "PRE_SALES"
    assert index_same[("finance", "map_load")].aux_steps[0].name == "PRE_FIN"

    pkg_dup = _make_package(
        "PKG_SALES_ALT", folder="SALES", mapping_name="MAP_LOAD", aux_step_name="PRE_ALT"
    )
    with pytest.raises(NameCollisionError, match="SALES/PKG_SALES_LOAD"):
        build_pkg_by_map([pkg_sales, pkg_dup])


def test_cross_folder_same_named_mappings_attach_correct_package_and_dag_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_dir = tmp_path / "xmls"
    xml_dir.mkdir()
    (xml_dir / "sales_pkg.xml").write_bytes(
        _odi_package_xml(
            folder_name="SALES",
            mapping_name="MAP_LOAD",
            package_name="PKG_SALES_LOAD",
            target_table="DIM_SALES_CUST",
            aux_step_name="PRE_SALES_VAR",
        )
    )
    (xml_dir / "finance_pkg.xml").write_bytes(
        _odi_package_xml(
            folder_name="FINANCE",
            mapping_name="MAP_LOAD",
            package_name="PKG_FIN_LOAD",
            target_table="DIM_FIN_CUST",
            aux_step_name="PRE_FIN_VAR",
        )
    )

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    rc_ing = main(
        [
            "ingest",
            "--input",
            str(xml_dir),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    ing_out = json.loads(capsys.readouterr().out)
    assert rc_ing == 0
    assert ing_out["mappings_count"] == 2
    assert ing_out["packages_count"] == 2

    rc_prop = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    prop_out = json.loads(capsys.readouterr().out)
    assert rc_prop == 0
    assert prop_out["proposals_count"] == 2

    p_sales = HierarchyProposal.from_yaml(prop_dir / proposal_filename("SALES", "PKG_SALES_LOAD"))
    p_fin = HierarchyProposal.from_yaml(prop_dir / proposal_filename("FINANCE", "PKG_FIN_LOAD"))
    assert p_sales.artifact_id == "SALES/MAP_LOAD"
    assert p_sales.package_name == "PKG_SALES_LOAD"
    assert p_sales.auxiliary_steps == ["PRE_SALES_VAR"]
    assert p_sales.cosmos_dag_path == "airflow/dags/dag_pkg_sales_load.py"

    assert p_fin.artifact_id == "FINANCE/MAP_LOAD"
    assert p_fin.package_name == "PKG_FIN_LOAD"
    assert p_fin.auxiliary_steps == ["PRE_FIN_VAR"]
    assert p_fin.cosmos_dag_path == "airflow/dags/dag_pkg_fin_load.py"

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice")
        == 0
    )
    capsys.readouterr()

    rc_conv = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out["diagnostics"]
    assert conv_out["result"] == "OK"

    sales_dag = (dbt_dir / "airflow" / "dags" / "dag_pkg_sales_load.py").read_text(encoding="utf-8")
    fin_dag = (dbt_dir / "airflow" / "dags" / "dag_pkg_fin_load.py").read_text(encoding="utf-8")
    ast.parse(sales_dag)
    ast.parse(fin_dag)
    assert "PRE_SALES_VAR" in sales_dag and "PRE_FIN_VAR" not in sales_dag
    assert "PRE_FIN_VAR" in fin_dag and "PRE_SALES_VAR" not in fin_dag
    assert "odi_fail_closed_guard" not in sales_dag
    assert "odi_fail_closed_guard" not in fin_dag

    monkeypatch.setattr(
        odi_cli,
        "validate_dbt_compile",
        lambda *_a, **_kw: DbtValidationReport(status="PASS", dbt_version="1.12.8"),
    )
    monkeypatch.setattr(odi_cli, "_dag_slice_diagnostics", lambda *_a, **_kw: [])
    rc_val = main(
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
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out["diagnostics"]
    assert val_out["orphaned_files"] == []


def test_standalone_mapping_never_borrows_other_folders_package(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_sales = _make_mapping(
        "MAP_LOAD", folder="SALES", target_table="DIM_SALES", package_name="PKG_SALES"
    )
    p_sales = _make_package(
        "PKG_SALES", folder="SALES", mapping_name="MAP_LOAD", aux_step_name="PRE_SALES_ONLY"
    )
    m_fin_standalone = _make_mapping(
        "MAP_LOAD", folder="FINANCE", target_table="DIM_FIN", package_name=None
    )

    ir_dir = _write_ir_corpus(tmp_path, [m_sales, m_fin_standalone], [p_sales])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    prop_sales = HierarchyProposal.from_yaml(prop_dir / proposal_filename("SALES", "PKG_SALES"))
    prop_fin = HierarchyProposal.from_yaml(prop_dir / proposal_filename("FINANCE", "MAP_LOAD"))
    assert prop_sales.package_name == "PKG_SALES"
    assert prop_sales.auxiliary_steps == ["PRE_SALES_ONLY"]
    assert prop_fin.package_name is None
    assert prop_fin.auxiliary_steps == []
    assert prop_fin.cosmos_dag_path == "airflow/dags/dag_map_load.py"

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="bob")
        == 0
    )
    capsys.readouterr()

    rc_conv = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out["diagnostics"]

    fin_dag = (dbt_dir / "airflow" / "dags" / "dag_map_load.py").read_text(encoding="utf-8")
    assert "aux_" not in fin_dag
    assert "shared_staging_gate >> dbt_group" in fin_dag
    assert "PRE_SALES_ONLY" not in fin_dag


def test_normalize_document_derives_package_folder_when_snp_package_omits_ifolder(
    tmp_path: Path,
) -> None:
    xml_path = tmp_path / "pkg_no_ifolder.xml"
    xml_path.write_bytes(
        _odi_package_xml(
            folder_name="SALES",
            mapping_name="MAP_LOAD",
            package_name="PKG_NO_IFOLDER",
            target_table="DIM_SALES",
            include_pkg_ifolder=False,
        )
    )
    doc = load_odi_xml(xml_path)
    maps, _reusables, pkg, _diags, accepted = normalize_document(doc)
    assert accepted and len(maps) == 1 and pkg is not None
    assert pkg.folder_name == "SALES"
    assert pkg.mapping_folder_name == "SALES"
    assert package_mapping_key(pkg) == ("sales", "map_load")


def test_ir_filename_disambiguation_and_fail_closed_name_collision_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _safe_filename("SALES", "Load-Cust") != _safe_filename("SALES", "LOAD_CUST")
    assert _safe_filename("SALES", "A B") != _safe_filename("SALES", "A_B")
    assert _safe_filename("A", "B/C") != _safe_filename("A/B", "C")
    assert _safe_filename("F1", "MAP_X", "same-gid") != _safe_filename("F2", "MAP_X", "same-gid")

    m1 = _make_mapping("Load-Cust", folder="SALES")
    m2 = _make_mapping("LOAD_CUST", folder="SALES")
    corpus = NormalizedCorpus(files_parsed=2, mappings=[m1, m2])
    with pytest.raises(NameCollisionError, match="mappings/collision.json"):
        plan_ir_paths(corpus, filename_fn=lambda *_a: "collision.json")

    xml_a = tmp_path / "a.xml"
    xml_b = tmp_path / "b.xml"
    xml_a.write_bytes(
        _odi_package_xml(
            folder_name="SALES", mapping_name="Load-Cust", package_name=None, target_table="DIM_1"
        )
    )
    xml_b.write_bytes(
        _odi_package_xml(
            folder_name="SALES", mapping_name="LOAD_CUST", package_name=None, target_table="DIM_2"
        )
    )
    ir_dir = tmp_path / "ir_collide"
    state_db = tmp_path / "state.db"
    monkeypatch.setattr(odi_cli, "_safe_filename", lambda *_a: "forced_same.json")
    with pytest.raises(NameCollisionError, match="mappings/forced_same.json"):
        main(
            [
                "ingest",
                "--input",
                str(xml_a),
                str(xml_b),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
            ]
        )
    assert not ir_dir.exists()


def test_proposal_collision_fails_closed_even_on_force_and_intra_proposal_target_collision(
    tmp_path: Path,
) -> None:
    m_a = _make_mapping("MAP_A", folder="SALES", target_table="DIM_A")
    m_b = _make_mapping("MAP_B", folder="SALES", target_table="DIM_B")
    prop_a = build_hierarchy_proposal(m_a, target_dialect="duckdb")
    prop_b = build_hierarchy_proposal(m_b, target_dialect="duckdb")
    shared_path = tmp_path / "shared.yml"
    assert write_proposal_guarded(prop_a, shared_path, force=False) == "WRITTEN"
    with pytest.raises(NameCollisionError, match="SALES/MAP_A"):
        write_proposal_guarded(prop_b, shared_path, force=True)

    m_two_tgts = MappingIR(
        source_file="two_tgts.xml",
        source_sha256="c" * 64,
        folder_name="SALES",
        mapping_name="MAP_DUP_TGTS",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[AttributeIR(attr_id="s1", name="ID", datatype="NUMBER")],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM-CUST",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="SALES",
                table_name="DIM-CUST",
                attributes=[
                    AttributeIR(attr_id="t1", name="ID", datatype="NUMBER", expression="SRC_A.ID")
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
            ComponentIR(
                comp_id="3",
                name="DIM_CUST",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="SALES",
                table_name="DIM_CUST",
                attributes=[
                    AttributeIR(attr_id="t2", name="ID", datatype="NUMBER", expression="SRC_A.ID")
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp="DIM-CUST", to_cp="I"),
            ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp="DIM_CUST", to_cp="I"),
        ],
    )
    with pytest.raises(NameCollisionError, match="models/marts/sales/dim_cust.sql"):
        build_hierarchy_proposal(m_two_tgts, target_dialect="duckdb")


def test_emit_files_cosmos_dag_and_scaffold_fail_closed_with_name_collision_error(
    tmp_path: Path,
) -> None:
    case_root = tmp_path / "case_batch"
    with pytest.raises(NameCollisionError, match="models/marts/sales/dim_cust.sql"):
        emit_files(
            case_root,
            [
                GeneratedFile(
                    relative_path=Path("models/marts/sales/Dim_Cust.sql"),
                    content="select 1 as id\n",
                    file_kind="sql_model",
                ),
                GeneratedFile(
                    relative_path=Path("models/marts/sales/dim_cust.sql"),
                    content="select 2 as id\n",
                    file_kind="sql_model",
                ),
            ],
            source_artifact="SALES/MAP_X",
        )
    assert not list(case_root.rglob("*.sql"))

    shared_root = tmp_path / "shared_emit"
    reg = NameRegistry(case_insensitive=True)
    f_one = GeneratedFile(
        relative_path=Path("models/marts/sales/dim_cust.sql"),
        content="-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\nselect 1 as id\n",
        file_kind="sql_model",
    )
    f_two = GeneratedFile(
        relative_path=Path("models/marts/sales/DIM_CUST.sql"),
        content="-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\nselect 2 as id\n",
        file_kind="sql_model",
    )
    emit_files(shared_root, [f_one], source_artifact="SALES/Load-Cust", name_registry=reg)
    with pytest.raises(NameCollisionError, match="SALES/Load-Cust"):
        emit_files(shared_root, [f_two], source_artifact="SALES/LOAD_CUST", name_registry=reg)
    assert "select 1 as id" in (shared_root / "models/marts/sales/dim_cust.sql").read_text(
        encoding="utf-8"
    )

    m_dash = _make_mapping("Load-Cust", folder="SALES", target_table="DIM_A")
    m_under = _make_mapping("LOAD_CUST", folder="SALES", target_table="DIM_B")
    p_dash = build_hierarchy_proposal(m_dash, target_dialect="duckdb")
    p_under = build_hierarchy_proposal(m_under, target_dialect="duckdb")
    dag_reg = NameRegistry(case_insensitive=True)
    build_cosmos_dag_file(m_dash, p_dash, name_registry=dag_reg)
    with pytest.raises(NameCollisionError, match="airflow/dags/dag_load_cust.py"):
        build_cosmos_dag_file(m_under, p_under, name_registry=dag_reg)

    with pytest.raises(NameCollisionError, match="load_cust"):
        build_dbt_project_scaffold_files([p_dash, p_under], packages_mode="local")


def test_cli_convert_fails_closed_on_dag_cross_folder_model_and_staging_collisions(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_dash = _make_mapping("Load-Cust", folder="SALES", target_table="DIM_A", source_table="SRC_A")
    m_under = _make_mapping("LOAD_CUST", folder="SALES", target_table="DIM_B", source_table="SRC_B")
    ir_a = _write_ir_corpus(tmp_path / "case_a", [m_dash, m_under])
    prop_a = tmp_path / "case_a" / "proposals"
    dbt_a = tmp_path / "case_a" / "dbt"
    db_a = tmp_path / "case_a" / "state.db"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_a),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_a),
                "--state-db",
                str(db_a),
            ]
        )
        == 0
    )
    assert cli_approve(main,["approve", "--ir-dir", str(ir_a), "--proposal", str(prop_a), "--state-db", str(db_a)], principal="alice") == 0
    capsys.readouterr()

    rc_a = main(
        [
            "convert",
            "--proposal",
            str(prop_a),
            "--ir-dir",
            str(ir_a),
            "--dbt-dir",
            str(dbt_a),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(db_a),
            "--format",
            "json",
        ]
    )
    out_a = json.loads(capsys.readouterr().out)
    assert rc_a == 1
    assert out_a["result"] == "FAILED"
    assert any(
        d["code"] == "ODI-GEN-008" and "airflow/dags/dag_load_cust.py" in d["message"]
        for d in out_a["diagnostics"]
    )
    assert not (dbt_a / "airflow" / "dags" / "dag_load_cust.py").exists()
    sel_doc = yaml.safe_load((dbt_a / "selectors.yml").read_text(encoding="utf-8"))
    assert [s["name"] for s in (sel_doc.get("selectors") or [])] == []

    m_s = _make_mapping("MAP_SALES", folder="SALES", target_table="DIM_SHARED", source_table="SRC_S")
    m_f = _make_mapping(
        "MAP_FIN", folder="FINANCE", target_table="DIM_SHARED", source_table="SRC_F"
    )
    ir_b = _write_ir_corpus(tmp_path / "case_b", [m_s, m_f])
    prop_b = tmp_path / "case_b" / "proposals"
    dbt_b = tmp_path / "case_b" / "dbt"
    db_b = tmp_path / "case_b" / "state.db"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_b),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_b),
                "--state-db",
                str(db_b),
            ]
        )
        == 0
    )
    assert cli_approve(main,["approve", "--ir-dir", str(ir_b), "--proposal", str(prop_b), "--state-db", str(db_b)], principal="alice") == 0
    capsys.readouterr()

    rc_b = main(
        [
            "convert",
            "--proposal",
            str(prop_b),
            "--ir-dir",
            str(ir_b),
            "--dbt-dir",
            str(dbt_b),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(db_b),
            "--format",
            "json",
        ]
    )
    out_b = json.loads(capsys.readouterr().out)
    assert rc_b == 1
    assert any(
        d["code"] == "ODI-GEN-008" and "dim_shared" in d["message"].lower()
        for d in out_b["diagnostics"]
    )
    assert not list((dbt_b / "models" / "marts").rglob("*.sql"))
    assert "odi_fail_closed_guard" in (dbt_b / "airflow/dags/dag_map_sales.py").read_text(
        encoding="utf-8"
    )
    assert "odi_fail_closed_guard" in (dbt_b / "airflow/dags/dag_map_fin.py").read_text(
        encoding="utf-8"
    )

    m_st1 = _make_mapping("MAP_ST1", folder="SALES", target_table="DIM_ST1", source_table="SRC-A")
    m_st2 = _make_mapping("MAP_ST2", folder="SALES", target_table="DIM_ST2", source_table="SRC_A")
    ir_c = _write_ir_corpus(tmp_path / "case_c", [m_st1, m_st2])
    prop_c = tmp_path / "case_c" / "proposals"
    dbt_c = tmp_path / "case_c" / "dbt"
    db_c = tmp_path / "case_c" / "state.db"
    for m_item in (m_st1, m_st2):
        p = sign_proposal(build_hierarchy_proposal(m_item, target_dialect="duckdb"), mapping=m_item)
        pfile = prop_c / proposal_filename(p.folder_name, p.mapping_name)
        pfile.parent.mkdir(parents=True, exist_ok=True)
        pfile.write_text(p.to_yaml(), encoding="utf-8")

    rc_c = main(
        [
            "convert",
            "--proposal",
            str(prop_c),
            "--ir-dir",
            str(ir_c),
            "--dbt-dir",
            str(dbt_c),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(db_c),
            "--format",
            "json",
        ]
    )
    out_c = json.loads(capsys.readouterr().out)
    assert rc_c == 1
    assert any(
        d["code"] == "ODI-GEN-008" and "stg_raw__src_a.sql" in d["message"]
        for d in out_c["diagnostics"]
    )
    assert not (dbt_c / "models" / "staging" / "raw" / "stg_raw__src_a.sql").exists()

    dup_prop_dir = tmp_path / "case_d" / "proposals"
    dup_prop_dir.mkdir(parents=True)
    p_dup = sign_proposal(build_hierarchy_proposal(m_st1, target_dialect="duckdb"), mapping=m_st1)
    (dup_prop_dir / "first.yml").write_text(p_dup.to_yaml(), encoding="utf-8")
    (dup_prop_dir / "second.yml").write_text(p_dup.to_yaml(), encoding="utf-8")
    with pytest.raises(NameCollisionError, match="SALES/MAP_ST1"):
        main(
            [
                "convert",
                "--proposal",
                str(dup_prop_dir),
                "--ir-dir",
                str(ir_c),
                "--dbt-dir",
                str(tmp_path / "case_d" / "dbt"),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(tmp_path / "case_d" / "state.db"),
            ]
        )
