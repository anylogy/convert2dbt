"""Offline unit and dbt compile tests for Issue #5: delimited FILE Lookup seeds (odi2dbt)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from signing_helpers import cli_approve, enable_test_trust

from odi2dbt.analyze.complexity import assess_mapping
from odi2dbt.analyze.lookup_seeds import assess_file_lookup_component
from odi2dbt.cli import _merge_shared_yaml
from odi2dbt.cli import main as cli_main
from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
    merge_with_existing_project_files,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.ingest.normalizer import normalize_document, write_corpus_manifest, write_ir_json
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable, validate_dbt_compile
from odi2dbt.validate.offline_sql import run_offline_explain
from odi2dbt.validate.provenance_check import check_provenance_hashes
from odi2dbt.validate.static_validator import validate_dbt_project_static


def _attr(
    name: str,
    datatype: str = "VARCHAR2",
    length: int | None = 50,
    *,
    scale: int | None = None,
    direction: str = "OUTPUT",
    expression: str | None = None,
    is_pk: bool = False,
) -> AttributeIR:
    return AttributeIR(
        attr_id=f"a_{name}",
        name=name,
        datatype=datatype,
        length=length,
        scale=scale,
        direction=direction,  # type: ignore[arg-type]
        expression=expression,
        is_pk=is_pk,
    )


def _file_lookup_mapping(
    *,
    folder: str = "DW_SALES",
    mapping_name: str = "MAP_ORDERS_FILE_LKP",
    target_table: str = "TGT_ORDERS_ENRICHED",
    file_table: str = "country_codes.csv",
    file_props: dict[str, str] | None = None,
    file_kms: list[KnowledgeModuleIR] | None = None,
    lkp_kms: list[KnowledgeModuleIR] | None = None,
    file_role: str = "SOURCE",
    file_to_driver: bool = False,
    extra_file_conn: ConnectionIR | None = None,
    file_attrs: list[AttributeIR] | None = None,
) -> MappingIR:
    if file_props is None:
        file_props = {"FILE_FORMAT": "D", "FILE_SEP_FIELD": "\\u002c", "FILE_FIRST_ROW": "1"}
    if file_attrs is None:
        file_attrs = [
            _attr("COUNTRY_CD", "STRING", 10),
            _attr("COUNTRY_NAME", "STRING", 100),
            _attr("FX_RATE", "NUMERIC", 12, scale=4),
        ]
    src_orders = ComponentIR(
        comp_id="c_ord",
        name="SRC_ORDERS",
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="ERP",
        table_name="SRC_ORDERS",
        technology="ORACLE",
        attributes=[
            _attr("ORDER_ID", "NUMBER", 10, scale=0),
            _attr("COUNTRY_CD", "VARCHAR2", 10),
            _attr("AMOUNT", "NUMBER", 12, scale=2),
        ],
    )
    file_comp = ComponentIR(
        comp_id="c_file",
        name="REF_COUNTRY_FILE",
        comp_type="FILE",
        role=file_role,  # type: ignore[arg-type]
        model_name="SOURCEFILES",
        table_name=file_table,
        technology="FILE",
        attributes=file_attrs,
        properties=file_props,
        knowledge_modules=file_kms or [],
    )
    lkp = ComponentIR(
        comp_id="c_lkp",
        name="LKP_COUNTRY",
        comp_type="LOOKUP",
        role="TRANSFORM",
        properties={
            "LOOKUP_CONDITION": "SRC_ORDERS.COUNTRY_CD = REF_COUNTRY_FILE.COUNTRY_CD",
            "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            "NO_MATCH_ROWS": "NULL_VALUES",
        },
        cp_properties={
            "INPUT1": {"LOOKUP_INPUT_ROLE": "DRIVER"},
            "INPUT2": {"LOOKUP_INPUT_ROLE": "LOOKUP"},
        },
        knowledge_modules=lkp_kms or [],
    )
    tgt = ComponentIR(
        comp_id="c_tgt",
        name=target_table,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="DW",
        table_name=target_table,
        technology="ORACLE",
        attributes=[
            _attr("ORDER_ID", "NUMBER", 10, scale=0, direction="TARGET", expression="SRC_ORDERS.ORDER_ID", is_pk=True),
            _attr("COUNTRY_CD", "VARCHAR2", 10, direction="TARGET", expression="SRC_ORDERS.COUNTRY_CD"),
            _attr("COUNTRY_NAME", "VARCHAR2", 100, direction="TARGET", expression="REF_COUNTRY_FILE.COUNTRY_NAME"),
            _attr("FX_RATE", "NUMBER", 12, scale=4, direction="TARGET", expression="REF_COUNTRY_FILE.FX_RATE"),
        ],
        knowledge_modules=[
            KnowledgeModuleIR(
                km_type="IKM",
                name="IKM Oracle Insert",
                options={"TRUNCATE_TARGET_TABLE": "true"},
            )
        ],
    )
    if file_to_driver:
        conns = [
            ConnectionIR(from_comp="REF_COUNTRY_FILE", from_cp="OUT", to_comp="LKP_COUNTRY", to_cp="INPUT1"),
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUT", to_comp="LKP_COUNTRY", to_cp="INPUT2"),
            ConnectionIR(from_comp="LKP_COUNTRY", from_cp="OUT", to_comp=target_table, to_cp="IN"),
        ]
    else:
        conns = [
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUT", to_comp="LKP_COUNTRY", to_cp="INPUT1"),
            ConnectionIR(from_comp="REF_COUNTRY_FILE", from_cp="OUT", to_comp="LKP_COUNTRY", to_cp="INPUT2"),
            ConnectionIR(from_comp="LKP_COUNTRY", from_cp="OUT", to_comp=target_table, to_cp="IN"),
        ]
    if extra_file_conn is not None:
        conns.append(extra_file_conn)
    return MappingIR(
        source_file="test_file_lkp.xml",
        source_sha256="b" * 64,
        folder_name=folder,
        project_name="PRJ",
        mapping_name=mapping_name,
        source_technologies=["ORACLE", "FILE"],
        target_technologies=["ORACLE"],
        components=[src_orders, file_comp, lkp, tgt],
        connections=conns,
    )


def _materialize_odi_project(
    dbt_dir: Path,
    mappings: list[MappingIR],
    *,
    dialect: str = "duckdb",
    force: bool = False,
) -> dict[str, object]:
    cfg = ProjectConfig(target_dialect=dialect, overrides=OverridesConfig())
    engine = DeterministicOdiEngine()
    results = []
    summaries = []
    for m in mappings:
        prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=cfg.overrides)
        res = engine.convert(m, prop, cfg)
        results.append((prop, m, res))
        summaries.append(emit_files(dbt_dir, res.files, force=force, source_artifact=m.artifact_id))
    shared_files, shared_diags, _ = _merge_shared_yaml(results, dbt_dir=dbt_dir)
    scaffold = build_dbt_project_scaffold_files(
        [p for p, _, _ in results],
        packages_mode="local",
    )
    merged_proj, merge_diags = merge_with_existing_project_files(
        dbt_dir, scaffold + shared_files, force=force
    )
    proj_sum = emit_files(dbt_dir, merged_proj, force=force, source_artifact="project")
    pkg_diags = install_vendored_packages(dbt_dir)
    assert not pkg_diags, [d.message for d in pkg_diags]
    return {
        "results": results,
        "summaries": summaries,
        "shared_diags": shared_diags,
        "merge_diags": merge_diags,
        "proj_sum": proj_sum,
    }


def test_delimited_file_lookup_with_lkm_file_to_sql_scaffolds_seed_and_passes_dbt_compile(
    tmp_path: Path,
) -> None:
    m = _file_lookup_mapping(
        file_kms=[KnowledgeModuleIR(km_type="LKM", name="LKM File to SQL")],
        lkp_kms=[KnowledgeModuleIR(km_type="LKM", name="LKM File to Oracle (SQLLDR)")],
    )
    rec = assess_mapping(m)
    assert rec.route == "DETERMINISTIC", (rec.route, rec.triggers)
    assert "FILE_DATASTORE" not in rec.triggers
    assert "LKM_TRANSPORT_OFFLOAD" not in rec.triggers
    assert not any(d.code == "ODI-ANA-003" for d in rec.diagnostics)

    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    assert prop.offload_tasks == []
    assert prop.cosmos_dag_kind == "DbtDag"
    assert not any(pm.source_component == "REF_COUNTRY_FILE" for pm in prop.models)

    dbt_dir = tmp_path / "dbt_proj"
    out = _materialize_odi_project(dbt_dir, [m], dialect="duckdb")
    _, _, res = out["results"][0]  # type: ignore[index]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert any(d.code == "ODI-SED-001" and d.severity == ErrorSeverity.INFO for d in res.diagnostics)

    seed_csv = dbt_dir / "seeds" / "dw_sales" / "lkp_country_codes.csv"
    seeds_yml = dbt_dir / "seeds" / "dw_sales" / "_seeds.yml"
    assert seed_csv.is_file()
    assert seeds_yml.is_file()
    assert seed_csv.read_text(encoding="utf-8") == "COUNTRY_CD,COUNTRY_NAME,FX_RATE\n"

    seeds_doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    assert seeds_doc["version"] == 2
    assert seeds_doc["seeds"][0]["name"] == "lkp_country_codes"
    assert "delimiter" not in seeds_doc["seeds"][0]["config"]
    col_types = seeds_doc["seeds"][0]["config"]["column_types"]
    assert list(col_types.keys()) == ["COUNTRY_CD", "COUNTRY_NAME", "FX_RATE"]
    assert all(isinstance(v, str) and v for v in col_types.values())

    # No warehouse source() declared for the FILE lookup seed.
    assert not (dbt_dir / "models" / "staging" / "sourcefiles").exists()

    # Generated intermediate/mart SQL uses {{ ref('lkp_country_codes') }}
    sql_texts = "\n".join(p.read_text(encoding="utf-8") for p in (dbt_dir / "models").rglob("*.sql"))
    assert "{{ ref('lkp_country_codes') }}" in sql_texts

    # Gate 1 static validation + offline DuckDB EXPLAIN + Gate 2 schema-freeze
    static_rep = validate_dbt_project_static(
        dbt_dir,
        target_dialect="duckdb",
        mappings=[m],
        schema_freeze=True,
        packages_mode="local",
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    assert static_rep.schema_freeze_status == "PASS"

    # Provenance hash check passes on _seeds.yml and ignores .csv
    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags, [d.message for d in prov_diags]

    # Real dbt-core v1 compile against offline DuckDB stub profile
    assert find_dbt_executable() is not None, "dbt-core v1 must be installed for compile test"
    compile_rep = validate_dbt_compile(dbt_dir, offline_stubs=True, command="compile")
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]


def test_pipe_delimited_oracle_seed_and_non_overwrite_with_force(tmp_path: Path) -> None:
    m = _file_lookup_mapping(
        file_table="FX_RATES.psv",
        file_props={"FILE_FORMAT": "D", "FILE_SEP_FIELD": "\\u007c", "FILE_FIRST_ROW": "1"},
    )
    dbt_dir = tmp_path / "dbt_oracle"
    out1 = _materialize_odi_project(dbt_dir, [m], dialect="oracle")
    _, _, res1 = out1["results"][0]  # type: ignore[index]
    assert res1.status == "CONVERTED", [d.message for d in res1.diagnostics]

    seed_csv = dbt_dir / "seeds" / "dw_sales" / "lkp_fx_rates.csv"
    seeds_yml = dbt_dir / "seeds" / "dw_sales" / "_seeds.yml"
    assert seed_csv.read_text(encoding="utf-8") == "COUNTRY_CD|COUNTRY_NAME|FX_RATE\n"
    doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    assert doc["seeds"][0]["config"]["delimiter"] == "|"
    assert "varchar2" in doc["seeds"][0]["config"]["column_types"]["COUNTRY_CD"].lower()

    static_rep = validate_dbt_project_static(
        dbt_dir, target_dialect="oracle", mappings=[m], schema_freeze=True, packages_mode="local"
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    compile_rep = validate_dbt_compile(dbt_dir, offline_stubs=True, command="compile")
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]

    # Populate user rows and verify BOTH force=False and force=True never overwrite the CSV.
    user_csv = "COUNTRY_CD|COUNTRY_NAME|FX_RATE\nUS|United States|1.0000\n"
    seed_csv.write_text(user_csv, encoding="utf-8")
    for force_flag in (False, True):
        out_re = _materialize_odi_project(dbt_dir, [m], dialect="oracle", force=force_flag)
        s = out_re["summaries"][0]  # type: ignore[index]
        assert seed_csv.read_text(encoding="utf-8") == user_csv
        assert seed_csv.resolve() in s.files_preserved_seeds
        assert not s.files_skipped_human_edit
        assert any(d.code == "ODI-SED-003" and d.severity == ErrorSeverity.INFO for d in s.diagnostics)

    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags


def test_normalizer_captures_snptable_file_format_and_sep_from_xml(tmp_path: Path) -> None:
    xml_text = """<?xml version="1.0" encoding="UTF-8"?>
<SunopsisExport>
  <Admin RepositoryVersion="05.02.02.10"/>
  <Object class="com.sunopsis.dwg.dbobj.SnpProject">
    <Field name="IProject" type="com.sunopsis.sql.DbInt"><![CDATA[1]]></Field>
    <Field name="ProjectCode" type="java.lang.String"><![CDATA[PRJ]]></Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpFolder">
    <Field name="IFolder" type="com.sunopsis.sql.DbInt"><![CDATA[2]]></Field>
    <Field name="IProject" type="com.sunopsis.sql.DbInt"><![CDATA[1]]></Field>
    <Field name="FolderName" type="java.lang.String"><![CDATA[FIN]]></Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpModel">
    <Field name="IMod" type="com.sunopsis.sql.DbInt"><![CDATA[10]]></Field>
    <Field name="CodMod" type="java.lang.String"><![CDATA[REF_FILES]]></Field>
    <Field name="TechIntName" type="java.lang.String"><![CDATA[FILE]]></Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpTable">
    <Field name="ITable" type="com.sunopsis.sql.DbInt"><![CDATA[20]]></Field>
    <Field name="IMod" type="com.sunopsis.sql.DbInt"><![CDATA[10]]></Field>
    <Field name="GlobalId" type="java.lang.String"><![CDATA[guid-tbl-20]]></Field>
    <Field name="ResName" type="java.lang.String"><![CDATA[rates_ref.csv]]></Field>
    <Field name="FileFormat" type="java.lang.String"><![CDATA[D]]></Field>
    <Field name="FileSepField" type="java.lang.String"><![CDATA[\\u002c]]></Field>
    <Field name="FileFirstRow" type="com.sunopsis.sql.DbInt"><![CDATA[1]]></Field>
    <Field name="FileEncField" type="java.lang.String">null</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapping">
    <Field name="IMapping" type="com.sunopsis.sql.DbInt"><![CDATA[100]]></Field>
    <Field name="IFolder" type="com.sunopsis.sql.DbInt"><![CDATA[2]]></Field>
    <Field name="IProject" type="com.sunopsis.sql.DbInt"><![CDATA[1]]></Field>
    <Field name="Name" type="java.lang.String"><![CDATA[MAP_XML_FILE]]></Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapRef">
    <Field name="IMapRef" type="com.sunopsis.sql.DbInt"><![CDATA[200]]></Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt"><![CDATA[100]]></Field>
    <Field name="RefGuid" type="java.lang.String"><![CDATA[guid-tbl-20]]></Field>
    <Field name="IRefId" type="com.sunopsis.sql.DbInt"><![CDATA[20]]></Field>
    <Field name="QualifiedName" type="java.lang.String"><![CDATA[REF_FILES.rates_ref.csv]]></Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapComp">
    <Field name="IMapComp" type="com.sunopsis.sql.DbInt"><![CDATA[300]]></Field>
    <Field name="IOwnerMapping" type="com.sunopsis.sql.DbInt"><![CDATA[100]]></Field>
    <Field name="Name" type="java.lang.String"><![CDATA[RATES_FILE]]></Field>
    <Field name="TypeName" type="java.lang.String"><![CDATA[FILE]]></Field>
    <Field name="IMapRef" type="com.sunopsis.sql.DbInt"><![CDATA[200]]></Field>
  </Object>
</SunopsisExport>
"""
    xml_file = tmp_path / "file_meta.xml"
    xml_file.write_text(xml_text, encoding="utf-8")
    doc = load_odi_xml(xml_file)
    mappings, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    assert len(mappings) == 1
    comp = mappings[0].components[0]
    assert comp.properties["FILE_FORMAT"] == "D"
    assert comp.properties["FILE_SEP_FIELD"] == "\\u002c"
    assert comp.properties["FILE_FIRST_ROW"] == "1"
    assert "FILE_ENC_FIELD" not in comp.properties


@pytest.mark.parametrize(
    ("case", "kwargs"),
    [
        ("fixed_width", {"file_props": {"FILE_FORMAT": "F"}}),
        ("vsam", {"file_props": {"FILE_FORMAT": "VSAM"}}),
        ("missing_file_format", {"file_props": {}}),
        ("multi_char_delimiter", {"file_props": {"FILE_FORMAT": "D", "FILE_SEP_FIELD": "||"}}),
        ("preamble_rows_gt_1", {"file_props": {"FILE_FORMAT": "D", "FILE_FIRST_ROW": "3"}}),
        ("non_dot_decimal", {"file_props": {"FILE_FORMAT": "D", "FILE_DEC_SEP": ","}}),
        ("file_as_lookup_driver", {"file_to_driver": True}),
        ("non_sql_km", {"file_kms": [KnowledgeModuleIR(km_type="LKM", name="LKM File to SQL", has_non_sql_steps=True)]}),
        ("sqoop_km", {"file_kms": [KnowledgeModuleIR(km_type="LKM", name="LKM File to Hive (Sqoop)")]}),
        ("missing_attributes", {"file_attrs": []}),
    ],
)
def test_fixed_width_or_untrusted_file_lookup_stays_offload_and_emits_no_seed(
    case: str, kwargs: dict[str, object]
) -> None:
    m = _file_lookup_mapping(**kwargs)  # type: ignore[arg-type]
    rec = assess_mapping(m)
    assert rec.route == "OFFLOAD_ETL", (case, rec.route, rec.triggers)
    assert any(d.code == "ODI-ANA-003" for d in rec.diagnostics)

    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    assert prop.offload_tasks, f"{case}: expected OffloadTask"

    res = DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect="duckdb"))
    assert not any(f.file_kind == "seed_csv" for f in res.files)
    assert not res.shared.get("seeds")
    if case in ("fixed_width", "vsam"):
        assert res.status == "PARTIAL"
        assert any(
            d.code == "ODI-SED-002" and d.severity == ErrorSeverity.ERROR for d in res.diagnostics
        )


def test_target_file_and_non_lookup_file_source_stay_offload_and_fail_closed() -> None:
    # 1. Target FILE datastore
    tgt_file_map = MappingIR(
        source_file="tgt_file.xml",
        source_sha256="c" * 64,
        folder_name="DW_SALES",
        mapping_name="MAP_TO_FILE",
        components=[
            ComponentIR(
                comp_id="s1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="ERP",
                table_name="SRC_A",
                attributes=[_attr("ID", "NUMBER", 10)],
            ),
            ComponentIR(
                comp_id="t1",
                name="OUT_CSV",
                comp_type="FILE",
                role="TARGET",
                model_name="OUT_FILES",
                table_name="out.csv",
                technology="FILE",
                properties={"FILE_FORMAT": "D", "FILE_SEP_FIELD": ","},
                attributes=[_attr("ID", "NUMBER", 10, direction="TARGET", expression="SRC_A.ID")],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_A", from_cp="OUT", to_comp="OUT_CSV", to_cp="IN")],
    )
    rec_tgt = assess_mapping(tgt_file_map)
    assert rec_tgt.route == "OFFLOAD_ETL"
    assert "FILE_DATASTORE" in rec_tgt.triggers
    prop_tgt = build_hierarchy_proposal(tgt_file_map, target_dialect="duckdb")
    res_tgt = DeterministicOdiEngine().convert(tgt_file_map, prop_tgt, ProjectConfig(target_dialect="duckdb"))
    assert res_tgt.status == "PARTIAL"
    assert not any(f.file_kind == "seed_csv" for f in res_tgt.files)

    # 2. Delimited FILE feeding both a LOOKUP and another component (not lookup-only!)
    extra_join = ComponentIR(
        comp_id="c_jn",
        name="JN_EXTRA",
        comp_type="JOIN",
        role="TRANSFORM",
        properties={"JOIN_CONDITION": "SRC_ORDERS.COUNTRY_CD = REF_COUNTRY_FILE.COUNTRY_CD"},
    )
    mixed = _file_lookup_mapping(
        extra_file_conn=ConnectionIR(
            from_comp="REF_COUNTRY_FILE", from_cp="OUT", to_comp="JN_EXTRA", to_cp="INPUT2"
        )
    )
    mixed.components.append(extra_join)
    file_comp = next(c for c in mixed.components if c.name == "REF_COUNTRY_FILE")
    assert not assess_file_lookup_component(mixed, file_comp).eligible_for_seed
    assert assess_mapping(mixed).route == "OFFLOAD_ETL"


def test_offline_explain_and_dbt_compile_fail_closed_when_seed_csv_missing_or_empty(
    tmp_path: Path,
) -> None:
    m = _file_lookup_mapping()
    dbt_dir = tmp_path / "dbt_proj"
    _materialize_odi_project(dbt_dir, [m], dialect="duckdb")
    seed_csv = dbt_dir / "seeds" / "dw_sales" / "lkp_country_codes.csv"

    # Empty CSV (0 bytes) must fail closed in offline EXPLAIN.
    seed_csv.write_text("", encoding="utf-8")
    empty_rep = run_offline_explain(dbt_dir, target_dialect="duckdb")
    assert any("no header columns" in d.message for d in empty_rep.diagnostics)

    # Missing CSV must fail closed in BOTH offline EXPLAIN and real dbt compile.
    seed_csv.unlink()
    missing_rep = run_offline_explain(dbt_dir, target_dialect="duckdb")
    assert any("lkp_country_codes" in d.message for d in missing_rep.diagnostics)

    compile_rep = validate_dbt_compile(dbt_dir, offline_stubs=True, command="compile")
    assert not compile_rep.passed


def test_multi_mapping_shared_seed_deduplicates_and_conflicts_fail_closed(tmp_path: Path) -> None:
    m1 = _file_lookup_mapping(mapping_name="MAP_ONE", target_table="TGT_ORDERS_ONE")
    m2 = _file_lookup_mapping(mapping_name="MAP_TWO", target_table="TGT_ORDERS_TWO")
    dbt_dir = tmp_path / "dbt_shared"
    out = _materialize_odi_project(dbt_dir, [m1, m2], dialect="duckdb")
    assert not out["shared_diags"]

    # Conflicting schema for the same seed name across two mappings fails closed with ODI-GEN-008.
    m_conflict = _file_lookup_mapping(
        mapping_name="MAP_CONFLICT",
        target_table="TGT_ORDERS_CONFLICT",
        file_attrs=[
            _attr("COUNTRY_CD", "STRING", 10),
            _attr("DIFFERENT_COL", "STRING", 50),
        ],
    )
    out_conflict = _materialize_odi_project(tmp_path / "dbt_conflict", [m1, m_conflict], dialect="duckdb")
    assert any(
        d.code == "ODI-GEN-008" and d.severity == ErrorSeverity.ERROR
        for d in out_conflict["shared_diags"]  # type: ignore[union-attr]
    )


def test_multi_wave_merge_preserves_existing_seeds_yml_entries(tmp_path: Path) -> None:
    dbt_dir = tmp_path / "dbt_waves"
    m1 = _file_lookup_mapping(
        mapping_name="MAP_WAVE1", target_table="TGT_WAVE1", file_table="country_codes.csv"
    )
    _materialize_odi_project(dbt_dir, [m1], dialect="duckdb")

    m2 = _file_lookup_mapping(
        mapping_name="MAP_WAVE2", target_table="TGT_WAVE2", file_table="currency_rates.csv"
    )
    _materialize_odi_project(dbt_dir, [m2], dialect="duckdb")

    seeds_yml = dbt_dir / "seeds" / "dw_sales" / "_seeds.yml"
    doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    assert [s["name"] for s in doc["seeds"]] == ["lkp_country_codes", "lkp_currency_rates"]
    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags


def test_emit_files_never_overwrites_seed_csv_even_with_force(tmp_path: Path) -> None:
    rel = Path("seeds/dw_sales/lkp_rates.csv")
    csv_path = tmp_path / rel
    csv_path.parent.mkdir(parents=True)
    csv_path.write_text("CODE,RATE\nUSD,1.0\n", encoding="utf-8")

    gf = GeneratedFile(relative_path=rel, content="CODE,RATE\n", file_kind="seed_csv")
    summary = emit_files(tmp_path, [gf], force=True, source_artifact="TEST")
    assert csv_path.read_text(encoding="utf-8") == "CODE,RATE\nUSD,1.0\n"
    assert csv_path.resolve() in summary.files_preserved_seeds
    assert not summary.files_written
    assert any(d.code == "ODI-SED-003" for d in summary.diagnostics)


def test_cli_end_to_end_convert_validate_dag_manifests_and_seed_preservation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    enable_test_trust(monkeypatch)
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    m = _file_lookup_mapping(
        file_kms=[KnowledgeModuleIR(km_type="LKM", name="LKM File to SQL")],
    )
    write_ir_json(ir_dir / "mappings" / "m_orders_file_lkp.json", m.model_dump_json(indent=2))
    write_corpus_manifest(
        ir_dir / "manifest.json",
        CorpusManifest(run_id="r_issue5", files_parsed=1, mappings=["m_orders_file_lkp.json"]),
    )

    def _run_cli(argv: list[str]) -> tuple[int, dict[str, object]]:
        rc = cli_main([*argv, "--format", "json"])
        out_text = capsys.readouterr().out
        data = json.loads(out_text) if out_text.strip().startswith("{") else {}
        return rc, data

    rc, out = _run_cli(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
        ]
    )
    assert rc == 0, out

    rc = cli_approve(
        cli_main,
        [
            "approve",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ],
    )
    capsys.readouterr()
    assert rc == 0

    conv_argv = [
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
    ]
    rc, out = _run_cli(conv_argv)
    assert rc == 0, out

    seed_csv = dbt_dir / "seeds" / "dw_sales" / "lkp_country_codes.csv"
    assert seed_csv.read_text(encoding="utf-8") == "COUNTRY_CD,COUNTRY_NAME,FX_RATE\n"

    val_argv = [
        "validate",
        "--dbt-dir",
        str(dbt_dir),
        "--ir-dir",
        str(ir_dir),
        "--target-dialect",
        "duckdb",
        "--offline-stubs",
        "--dbt-compile",
        "--state-db",
        str(state_db),
    ]
    rc, out = _run_cli(val_argv)
    assert rc == 0, out

    # Real dbt target/manifest.json slices cleanly when a mart model references a FILE lookup seed.
    rc, out = _run_cli(["dag-manifests", "--dbt-dir", str(dbt_dir)])
    assert rc == 0, out
    assert out.get("blocked_groups") == 0, out

    # Populate user rows, re-run convert --force, and verify exit 0 + CSV preserved + validate 0.
    user_csv = "COUNTRY_CD,COUNTRY_NAME,FX_RATE\nUS,United States,1.0000\n"
    seed_csv.write_text(user_csv, encoding="utf-8")
    rc, out = _run_cli([*conv_argv, "--force"])
    assert rc == 0, out
    assert seed_csv.read_text(encoding="utf-8") == user_csv

    rc, out = _run_cli(val_argv)
    assert rc == 0, out
