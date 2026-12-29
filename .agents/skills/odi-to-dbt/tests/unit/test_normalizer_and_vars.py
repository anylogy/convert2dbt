from __future__ import annotations

from pathlib import Path

from odi2dbt.analyze.complexity import assess_mapping
from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.var_parser import VariableStore, resolve_mapping_vars
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.ir import AttributeIR, ComponentIR, MappingIR


def test_single_mapping_join_normalization_and_lineage(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_single_mapping_join.xml")
    mappings, reusables, packages, diags, accepted = normalize_document(doc)

    assert accepted is True
    assert packages == []
    assert len(reusables) == 0
    assert len(mappings) == 1

    m = mappings[0]
    assert m.mapping_name == "New_Mapping"
    assert m.project_name == "TESTPRJ"
    assert m.folder_name == "Copy of First Folder"
    assert len(m.components) == 5
    assert len(m.source_components) == 2
    assert len(m.target_components) == 1

    join_comp = next(c for c in m.components if c.comp_type == "JOIN")
    assert "JOIN_CONDITION" in join_comp.properties
    assert "I_DEPLOYMENT_HISTORY" in join_comp.properties["JOIN_CONDITION"]
    for c in m.components:
        assert "XMLDiagramSettings" not in c.properties

    has_pk = any(
        any(con["type"] == "PK" for con in c.constraints) for c in m.components
    )
    assert has_pk is True

    graph = build_component_graph(m)
    assert graph.has_cycle is False
    assert len(graph.topo_order) == 5
    assert len(graph.column_lineage) >= 1


def test_single_mapping_package_xkm_is_not_offload(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_pkg_single_mapping.xml")
    mappings, _, (pkg,), _, accepted = normalize_document(doc)

    assert accepted is True
    assert pkg.package_name == "New Package"
    assert pkg.mapping_name == "Copy (2) of New_Mapping"
    assert len(mappings) == 1

    m = mappings[0]
    assert m.package_name == "New Package"
    kms = [km for c in m.components for km in c.knowledge_modules]
    assert any(km.km_type == "XKM" and "XKM Oracle Extract" in km.name for km in kms)
    assert any(km.km_type == "IKM" and "IKM Oracle Insert" in km.name for km in kms)

    rec = assess_mapping(m)
    assert rec.route == "DETERMINISTIC"
    assert rec.complexity_tier == "MEDIUM"


def test_adwc_and_bdc_extracted_mappings_km_and_offload_classification(odi_fixtures_dir: Path) -> None:
    adwc_doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    adwc_maps, _, _, _, _ = normalize_document(adwc_doc, enforce_package_guard=False)
    assert len(adwc_maps) == 8

    by_name = {m.mapping_name: assess_mapping(m) for m in adwc_maps}
    assert by_name["MAP Load Date Dim"].route == "HYBRID_LLM"
    assert "ODI_REF_SUBSTITUTION" in by_name["MAP Load Date Dim"].triggers
    assert by_name["MAP Load Customer Dim"].route == "OFFLOAD_ETL"
    assert "FILE_DATASTORE" in by_name["MAP Load Customer Dim"].triggers
    assert by_name["MAP Load SALES FACT ANALYSIS"].route == "DETERMINISTIC"
    assert "AGGREGATE" in by_name["MAP Load SALES FACT ANALYSIS"].triggers
    assert "OLAP_CUBE" in by_name["MAP Load SalesFact Cube Object"].triggers

    bdc_doc = load_odi_xml(odi_fixtures_dir / "odi_etl_offload_bdc.xml")
    bdc_maps, _, _, _, _ = normalize_document(bdc_doc, enforce_package_guard=False)
    assert len(bdc_maps) == 7
    bdc_by_name = {m.mapping_name: assess_mapping(m) for m in bdc_maps}
    sqoop = bdc_by_name["MAP Load Customer Data to HIVE (Sqoop or Spark)"]
    # The package step picks one deployment spec, so its file staging KM decides the route.
    assert sqoop.route == "OFFLOAD_ETL"
    assert {d.code for d in sqoop.diagnostics}.isdisjoint({"ODI-ANA-002", "ODI-ANA-009"})
    assert bdc_by_name["MAP Load Customer Source Table from File"].route == "OFFLOAD_ETL"
    assert "LKM_TRANSPORT_OFFLOAD" in bdc_by_name["MAP Load Customer Source Table from File"].triggers


def test_variable_store_resolution_and_missing_var_diagnostic(tmp_path: Path) -> None:
    var_file = tmp_path / "odi_vars.yml"
    var_file.write_text(
        """
global:
  GLOBAL.ENV: PROD
TESTPRJ:
  TESTPRJ.RUN_DATE: "2026-12-05"
""",
        encoding="utf-8",
    )
    store = VariableStore()
    store.load_file(var_file)

    m = MappingIR(
        source_file="dummy.xml",
        source_sha256="abc",
        project_name="TESTPRJ",
        mapping_name="MAP_TEST",
        components=[
            ComponentIR(
                comp_id="1",
                name="FIL_1",
                comp_type="FILTER",
                properties={
                    "FILTER_CONDITION": "DT = #TESTPRJ.RUN_DATE AND ENV = #GLOBAL.ENV AND REGION = #TESTPRJ.MISSING_VAR"
                },
                attributes=[AttributeIR(attr_id="a1", name="COL1")],
            )
        ],
    )
    resolved, diags = resolve_mapping_vars(m, store)
    assert resolved["#TESTPRJ.RUN_DATE"] == "2026-12-05"
    assert resolved["#GLOBAL.ENV"] == "PROD"
    assert len(diags) == 1
    assert diags[0].code == "ODI-ING-002"
    assert "MISSING_VAR" in diags[0].message
