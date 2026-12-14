"""Offline unit and dbt compile tests for Issue #5: delimited flat-file Lookup seeds (inf2dbt)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from signing_helpers import cli_approve, enable_test_trust

from inf2dbt.analyze.complexity import assess_mapping
from inf2dbt.analyze.lookup_seeds import assess_flatfile_lookup
from inf2dbt.cli import main as cli_main
from inf2dbt.convert.dbt_emitter import (
    merge_with_existing_project_files,
    write_emitted_files,
)
from inf2dbt.convert.dbt_packages import install_vendored_packages
from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    emit_project_scaffolding,
    merge_schema_yml_files,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import EmittedFile, ErrorSeverity
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy
from inf2dbt.validate.dbt_validator import (
    find_dbt_executable,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.provenance_check import check_provenance_hashes
from inf2dbt.validate.static_validator import validate_project_directory


def _build_flatfile_lookup_xml(
    *,
    folder: str = "FIN_REF",
    lookup_table: str = "country_codes.csv",
    source_type: str = "Flat File",
    flatfile_tag: str = (
        '<FLATFILE CODEPAGE="UTF-8" CONSECDELIMITERSASONE="NO" DELIMITED="YES" '
        'DELIMITERS="," ESCAPE_CHARACTER="" KEEPESCAPECHAR="NO" LINESEQUENTIAL="YES" '
        'MULTIDELIMITERSASAND="NO" NULLCHARTYPE="ASCII" NULL_CHARACTER="*" '
        'PADBYTES="1" QUOTE_CHARACTER="DOUBLE" REPEATABLE="NO" ROWDELIMITER="0" '
        'SHIFTSENSITIVEDATA="NO" SKIPROWS="1" STRIPTRAILINGBLANKS="NO"/>'
    ),
    extra_lkp_tableattrs: str = "",
    extra_session_ext: str = "",
    extra_catalog_source: str = "",
) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2026 00:00:00" REPOSITORY_VERSION="187.96">
  <REPOSITORY NAME="REPO" VERSION="187" CODEPAGE="UTF-8" DATABASETYPE="Oracle">
    <FOLDER NAME="{folder}" DESCRIPTION="" OWNER="admin" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_ORDERS" DATABASETYPE="Oracle" DBDNAME="ERP">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="COUNTRY_CD" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      {extra_catalog_source}
      <TARGET NAME="TGT_ORDERS_ENRICHED" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="COUNTRY_CD" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="COUNTRY_NAME" DATATYPE="string" PRECISION="100" SCALE="0"/>
        <TARGETFIELD NAME="FX_RATE" DATATYPE="decimal" PRECISION="12" SCALE="4"/>
      </TARGET>
      <MAPPING NAME="m_orders_with_ff_lkp" ISVALID="YES">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier" REUSABLE="NO">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="COUNTRY_CD" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="AMOUNT" DATATYPE="decimal" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="12" SCALE="2"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="LKP_COUNTRY" TYPE="Lookup Procedure" REUSABLE="NO">
          <TRANSFORMFIELD NAME="in_COUNTRY_CD" DATATYPE="string" PORTTYPE="INPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="COUNTRY_CD" DATATYPE="string" PORTTYPE="LOOKUP"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="COUNTRY_NAME" DATATYPE="string" PORTTYPE="LOOKUP/OUTPUT"
                          PRECISION="100" SCALE="0"/>
          <TRANSFORMFIELD NAME="FX_RATE" DATATYPE="decimal" PORTTYPE="LOOKUP/OUTPUT"
                          PRECISION="12" SCALE="4"/>
          <TABLEATTRIBUTE NAME="Lookup table name" VALUE="{lookup_table}"/>
          <TABLEATTRIBUTE NAME="Lookup condition" VALUE="COUNTRY_CD = in_COUNTRY_CD"/>
          <TABLEATTRIBUTE NAME="Lookup policy on multiple match" VALUE="Use First Value"/>
          <TABLEATTRIBUTE NAME="Lookup caching enabled" VALUE="YES"/>
          <TABLEATTRIBUTE NAME="Source Type" VALUE="{source_type}"/>
          {extra_lkp_tableattrs}
          {flatfile_tag}
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ORDERS" TYPE="SOURCE" TRANSFORMATION_NAME="SRC_ORDERS"
                  TRANSFORMATION_TYPE="Source Definition" DBDNAME="ERP"/>
        <INSTANCE NAME="SQ_ORDERS" TYPE="TRANSFORMATION" TRANSFORMATION_NAME="SQ_ORDERS"
                  TRANSFORMATION_TYPE="Source Qualifier">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ORDERS"/>
        </INSTANCE>
        <INSTANCE NAME="LKP_COUNTRY" TYPE="TRANSFORMATION" TRANSFORMATION_NAME="LKP_COUNTRY"
                  TRANSFORMATION_TYPE="Lookup Procedure"/>
        <INSTANCE NAME="TGT_ORDERS_ENRICHED" TYPE="TARGET"
                  TRANSFORMATION_NAME="TGT_ORDERS_ENRICHED"
                  TRANSFORMATION_TYPE="Target Definition"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_ID"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="COUNTRY_CD"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="COUNTRY_CD"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="AMOUNT"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="AMOUNT"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="COUNTRY_CD"
                   TOINSTANCE="LKP_COUNTRY" TOFIELD="in_COUNTRY_CD"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID"
                   TOINSTANCE="TGT_ORDERS_ENRICHED" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="COUNTRY_CD"
                   TOINSTANCE="TGT_ORDERS_ENRICHED" TOFIELD="COUNTRY_CD"/>
        <CONNECTOR FROMINSTANCE="LKP_COUNTRY" FROMFIELD="COUNTRY_NAME"
                   TOINSTANCE="TGT_ORDERS_ENRICHED" TOFIELD="COUNTRY_NAME"/>
        <CONNECTOR FROMINSTANCE="LKP_COUNTRY" FROMFIELD="FX_RATE"
                   TOINSTANCE="TGT_ORDERS_ENRICHED" TOFIELD="FX_RATE"/>
      </MAPPING>
      <WORKFLOW NAME="wf_orders_ff_lkp">
        <SESSION NAME="s_orders_ff_lkp" MAPPINGNAME="m_orders_with_ff_lkp">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
          {extra_session_ext}
        </SESSION>
        <TASKINSTANCE NAME="s_orders_ff_lkp" TASKNAME="s_orders_ff_lkp" TASKTYPE="Session"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def _convert_xml_to_dir(
    tmp_path: Path,
    xml_text: str,
    *,
    target_dialect: str = "duckdb",
    dbt_dir: Path | None = None,
    force: bool = False,
) -> dict[str, object]:
    xml_path = tmp_path / "export.xml"
    xml_path.write_text(xml_text, encoding="utf-8")
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    corpus = normalize_bundles([bundle])
    mapping = corpus.mappings[0]
    wf = corpus.workflows[0]
    assessment, ana_diags = assess_mapping(mapping)
    proposal = plan_workflow_hierarchy(wf, [mapping], {mapping.artifact_id: assessment})
    cfg = ProjectConfig(target_dialect=target_dialect, packages_mode="local")
    engine = DeterministicConversionEngine()
    conv = engine.convert(
        mapping, proposal, target_dialect=target_dialect, project_config=cfg
    )
    scaffolding = emit_project_scaffolding(
        [proposal],
        [mapping],
        target_dialect=target_dialect,
        project_config=cfg,
    )
    all_files = merge_schema_yml_files(scaffolding + conv.files)
    out_dir = dbt_dir or (tmp_path / "dbt_proj")
    by_path = {ef.relative_path: ef for ef in all_files}
    merged, wave_diags = merge_with_existing_project_files(out_dir, by_path, force=force)
    summary = write_emitted_files(out_dir, list(merged.values()), force=force)
    pkg_diags = install_vendored_packages(out_dir)
    assert not pkg_diags, [d.message for d in pkg_diags]
    return {
        "mapping": mapping,
        "assessment": assessment,
        "ana_diags": ana_diags,
        "proposal": proposal,
        "conv": conv,
        "scaffolding": scaffolding,
        "files": all_files,
        "summary": summary,
        "wave_diags": wave_diags,
        "dbt_dir": out_dir,
    }


def test_delimited_flatfile_lookup_scaffolds_seed_and_passes_validate_and_dbt_compile(
    tmp_path: Path,
) -> None:
    out = _convert_xml_to_dir(tmp_path, _build_flatfile_lookup_xml(), target_dialect="duckdb")
    assessment = out["assessment"]
    conv = out["conv"]
    dbt_dir: Path = out["dbt_dir"]  # type: ignore[assignment]

    assert assessment.route == "DETERMINISTIC"  # type: ignore[attr-defined]
    assert "OFFLOAD_ETL" not in assessment.route  # type: ignore[attr-defined]
    assert conv.status == "CONVERTED", [d.message for d in conv.diagnostics]  # type: ignore[attr-defined]
    assert any(
        d.code == "INF-SED-001" and d.severity == ErrorSeverity.INFO
        for d in conv.diagnostics  # type: ignore[attr-defined]
    )

    seed_csv = dbt_dir / "seeds" / "fin_ref" / "lkp_country_codes.csv"
    seeds_yml = dbt_dir / "seeds" / "fin_ref" / "_seeds.yml"
    assert seed_csv.is_file()
    assert seeds_yml.is_file()
    assert seed_csv.read_text(encoding="utf-8") == "country_cd,country_name,fx_rate\n"

    seeds_doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    assert seeds_doc["version"] == 2
    assert len(seeds_doc["seeds"]) == 1
    entry = seeds_doc["seeds"][0]
    assert entry["name"] == "lkp_country_codes"
    assert "delimiter" not in entry["config"]
    col_types = entry["config"]["column_types"]
    assert list(col_types.keys()) == ["country_cd", "country_name", "fx_rate"]
    assert all(isinstance(v, str) and v for v in col_types.values())

    mart_sql = (
        dbt_dir / "models" / "marts" / "fin_ref" / "tgt_orders_enriched.sql"
    ).read_text(encoding="utf-8")
    assert "{{ ref('lkp_country_codes') }}" in mart_sql
    assert "source('fin_ref', 'country_codes" not in mart_sql

    # Flat-file lookup must NOT be emitted into warehouse _sources.yml.
    src_ymls = list((dbt_dir / "models" / "staging").rglob("*__sources.yml"))
    for sy in src_ymls:
        assert "country_codes" not in sy.read_text(encoding="utf-8")

    # Gate 1-3 static validation (including jinja_allowlist on _seeds.yml and schema-freeze)
    static_rep = validate_project_directory(
        dbt_dir,
        mappings=[out["mapping"]],  # type: ignore[list-item]
        target_dialect="duckdb",
        packages_mode="local",
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]

    # Provenance hash gate passes on _seeds.yml and ignores .csv
    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags, [d.message for d in prov_diags]

    # Gate 4A offline DuckDB EXPLAIN loads the emitted seed CSV + column_types
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]
    assert explain_rep.models_explained >= 2

    # Real dbt-core v1 compile against offline DuckDB stub profile
    assert find_dbt_executable() is not None, "dbt-core v1 must be installed for compile test"
    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]


def test_pipe_delimited_session_override_and_non_overwrite_with_force(tmp_path: Path) -> None:
    sess_ext = """
          <SESSTRANSFORMATIONINST SINSTANCENAME="LKP_COUNTRY" TRANSFORMATIONNAME="LKP_COUNTRY"
                                  TRANSFORMATIONTYPE="Lookup Procedure">
            <ATTRIBUTE NAME="Lookup source filename" VALUE="ref_countries.psv"/>
            <ATTRIBUTE NAME="Lookup source filetype" VALUE="Direct"/>
            <FLATFILE CODEPAGE="UTF-8" CONSECDELIMITERSASONE="NO" DELIMITED="YES"
                      DELIMITERS="|" ESCAPE_CHARACTER="" KEEPESCAPECHAR="NO"
                      LINESEQUENTIAL="YES" MULTIDELIMITERSASAND="NO"
                      NULLCHARTYPE="ASCII" NULL_CHARACTER="*" PADBYTES="1"
                      QUOTE_CHARACTER="DOUBLE" REPEATABLE="NO" ROWDELIMITER="0"
                      SHIFTSENSITIVEDATA="NO" SKIPROWS="1" STRIPTRAILINGBLANKS="NO"/>
          </SESSTRANSFORMATIONINST>"""
    xml = _build_flatfile_lookup_xml(flatfile_tag="", extra_session_ext=sess_ext)
    dbt_dir = tmp_path / "dbt_proj"
    out1 = _convert_xml_to_dir(tmp_path, xml, target_dialect="oracle", dbt_dir=dbt_dir)
    assert out1["conv"].status == "CONVERTED"  # type: ignore[attr-defined]

    seed_csv = dbt_dir / "seeds" / "fin_ref" / "lkp_ref_countries.csv"
    seeds_yml = dbt_dir / "seeds" / "fin_ref" / "_seeds.yml"
    assert seed_csv.read_text(encoding="utf-8") == "country_cd|country_name|fx_rate\n"
    doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    assert doc["seeds"][0]["config"]["delimiter"] == "|"
    assert "varchar2" in doc["seeds"][0]["config"]["column_types"]["country_cd"].lower()

    # Offline EXPLAIN and real dbt compile work even with Oracle types + pipe delimiter
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="oracle")
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]
    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]

    # Populate user data in the seed CSV and re-run convert with force=False AND force=True
    user_csv = "country_cd|country_name|fx_rate\nUS|United States|1.0000\nDE|Germany|0.9200\n"
    seed_csv.write_text(user_csv, encoding="utf-8")

    for force_flag in (False, True):
        out_re = _convert_xml_to_dir(
            tmp_path, xml, target_dialect="oracle", dbt_dir=dbt_dir, force=force_flag
        )
        summary = out_re["summary"]
        assert seed_csv.read_text(encoding="utf-8") == user_csv
        assert seed_csv.resolve() in summary.preserved_seeds  # type: ignore[attr-defined]
        assert not summary.skipped_human_edits  # type: ignore[attr-defined]
        assert any(
            d.code == "INF-SED-003" and d.severity == ErrorSeverity.INFO
            for d in summary.diagnostics  # type: ignore[attr-defined]
        )

    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags


def test_flatfile_lookup_inherits_delimited_metadata_from_catalog_source(tmp_path: Path) -> None:
    catalog_src = """
      <SOURCE NAME="LKP_REF_SRC" DATABASETYPE="Flat File" DBDNAME="FlatFile">
        <FLATFILE CODEPAGE="UTF-8" CONSECDELIMITERSASONE="NO" DELIMITED="YES"
                  DELIMITERS="," ESCAPE_CHARACTER="" KEEPESCAPECHAR="NO"
                  LINESEQUENTIAL="YES" MULTIDELIMITERSASAND="NO"
                  NULLCHARTYPE="ASCII" NULL_CHARACTER="*" PADBYTES="1"
                  QUOTE_CHARACTER="DOUBLE" REPEATABLE="NO" ROWDELIMITER="0"
                  SHIFTSENSITIVEDATA="NO" SKIPROWS="1" STRIPTRAILINGBLANKS="NO"/>
        <SOURCEFIELD NAME="COUNTRY_CD" DATATYPE="string" PRECISION="10" SCALE="0"/>
      </SOURCE>"""
    xml = _build_flatfile_lookup_xml(
        lookup_table="LKP_REF_SRC",
        flatfile_tag="",
        extra_catalog_source=catalog_src,
    )
    out = _convert_xml_to_dir(tmp_path, xml, target_dialect="duckdb")
    assert out["assessment"].route == "DETERMINISTIC"  # type: ignore[attr-defined]
    assert out["conv"].status == "CONVERTED"  # type: ignore[attr-defined]
    assert (out["dbt_dir"] / "seeds" / "fin_ref" / "lkp_ref_src.csv").is_file()  # type: ignore[operator]


@pytest.mark.parametrize(
    ("case", "kwargs", "expected_trigger"),
    [
        (
            "fixed_width",
            {
                "flatfile_tag": (
                    '<FLATFILE CODEPAGE="MS1252" DELIMITED="NO" DELIMITERS="," '
                    'QUOTE_CHARACTER="NONE" SKIPROWS="0"/>'
                )
            },
            "FIXED_WIDTH_FLAT_FILE",
        ),
        (
            "missing_flatfile_metadata",
            {"flatfile_tag": ""},
            "FLAT_FILE_LOOKUP_OFFLOAD",
        ),
        (
            "sql_override",
            {
                "extra_lkp_tableattrs": (
                    '<TABLEATTRIBUTE NAME="Lookup Sql Override" '
                    'VALUE="SELECT COUNTRY_CD, COUNTRY_NAME, FX_RATE FROM COUNTRY_CODES"/>'
                )
            },
            "FLAT_FILE_LOOKUP_OFFLOAD",
        ),
        (
            "indirect_file_list",
            {
                "extra_lkp_tableattrs": (
                    '<TABLEATTRIBUTE NAME="Lookup source filetype" VALUE="Indirect"/>'
                )
            },
            "FLAT_FILE_LOOKUP_OFFLOAD",
        ),
        (
            "multi_char_delimiter",
            {
                "flatfile_tag": (
                    '<FLATFILE CODEPAGE="UTF-8" DELIMITED="YES" DELIMITERS=",;" '
                    'QUOTE_CHARACTER="DOUBLE" SKIPROWS="1"/>'
                )
            },
            "FLAT_FILE_LOOKUP_OFFLOAD",
        ),
        (
            "skiprows_gt_1",
            {
                "flatfile_tag": (
                    '<FLATFILE CODEPAGE="UTF-8" DELIMITED="YES" DELIMITERS="," '
                    'QUOTE_CHARACTER="DOUBLE" SKIPROWS="3"/>'
                )
            },
            "FLAT_FILE_LOOKUP_OFFLOAD",
        ),
    ],
)
def test_untrusted_or_fixed_width_flatfile_lookup_fails_closed_and_offloads(
    tmp_path: Path,
    case: str,
    kwargs: dict[str, str],
    expected_trigger: str,
) -> None:
    xml = _build_flatfile_lookup_xml(**kwargs)
    xml_path = tmp_path / f"{case}.xml"
    xml_path.write_text(xml, encoding="utf-8")
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    corpus = normalize_bundles([bundle])
    mapping = corpus.mappings[0]
    wf = corpus.workflows[0]

    assessment, ana_diags = assess_mapping(mapping)
    assert assessment.route == "OFFLOAD_ETL", (case, assessment.route, assessment.triggers)
    assert expected_trigger in assessment.triggers
    assert any(d.code == "INF-ANA-003" for d in ana_diags)

    # Proposal must route to Apache Hop offload and emit NO seed CSV/YAML.
    proposal = plan_workflow_hierarchy(wf, [mapping], {mapping.artifact_id: assessment})
    assert mapping.mapping_name in proposal.offload_tasks
    cfg = ProjectConfig(target_dialect="duckdb")
    scaffolding = emit_project_scaffolding(
        [proposal], [mapping], target_dialect="duckdb", project_config=cfg
    )
    assert not any(ef.file_kind in ("seed_csv", "seeds_yml") for ef in scaffolding)

    # Even if forced through DeterministicConversionEngine directly, it must fail closed.
    forced_assessment = assessment.model_copy(update={"route": "DETERMINISTIC"})
    forced_prop = plan_workflow_hierarchy(wf, [mapping], {mapping.artifact_id: forced_assessment})
    conv = DeterministicConversionEngine().convert(
        mapping, forced_prop, target_dialect="duckdb", project_config=cfg
    )
    assert conv.status == "PARTIAL"
    assert any(
        d.code == "INF-SED-002" and d.severity == ErrorSeverity.ERROR for d in conv.diagnostics
    )
    mart = next(
        ef
        for ef in conv.files
        if "marts" in ef.relative_path.parts and ef.file_kind == "sql_model"
    )
    assert "TODO(inf2dbt): INF-SED-002" in mart.content


def test_vsam_flatfile_lookup_fails_closed() -> None:
    lkp_node = NodeIR(
        instance_name="LKP_VSAM",
        transformation_name="LKP_VSAM",
        node_type="Lookup Procedure",
        ports=[
            PortIR(name="in_ID", datatype="string", port_type="INPUT"),
            PortIR(name="ID", datatype="string", port_type="LOOKUP"),
            PortIR(
                name="VAL",
                datatype="string",
                port_type="LOOKUP",
                raw_port_type="LOOKUP/OUTPUT",
            ),
        ],
        attributes={
            "Source Type": "Flat File",
            "database_type": "VSAM",
            "flatfile_delimited": "NO",
            "Lookup table name": "VSAM_REF",
            "Lookup condition": "ID = in_ID",
        },
    )
    mapping = MappingIR(
        source_file="vsam.xml",
        source_sha256="a" * 64,
        folder_name="MAINFRAME",
        mapping_name="m_vsam_lkp",
        nodes=[lkp_node],
        connectors=[
            ConnectorIR(
                from_instance="SQ_A",
                from_field="ID",
                to_instance="LKP_VSAM",
                to_field="in_ID",
            )
        ],
    )
    ff = assess_flatfile_lookup(mapping, lkp_node)
    assert ff.is_flat_file and not ff.eligible_for_seed
    assert ff.offload_trigger == "FIXED_WIDTH_FLAT_FILE"
    assessment, _ = assess_mapping(mapping)
    assert assessment.route == "OFFLOAD_ETL"
    assert "FIXED_WIDTH_FLAT_FILE" in assessment.triggers


def test_offline_explain_and_dbt_compile_fail_closed_when_seed_csv_missing_or_empty(
    tmp_path: Path,
) -> None:
    out = _convert_xml_to_dir(tmp_path, _build_flatfile_lookup_xml(), target_dialect="duckdb")
    dbt_dir: Path = out["dbt_dir"]  # type: ignore[assignment]
    seed_csv = dbt_dir / "seeds" / "fin_ref" / "lkp_country_codes.csv"

    # Empty CSV (0 bytes) must fail closed in offline EXPLAIN.
    seed_csv.write_text("", encoding="utf-8")
    empty_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert not empty_rep.passed
    assert any("no header columns" in d.message for d in empty_rep.diagnostics)

    # Missing CSV must fail closed in BOTH offline EXPLAIN and real dbt compile.
    seed_csv.unlink()
    missing_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert not missing_rep.passed
    assert any("lkp_country_codes" in d.message for d in missing_rep.diagnostics)

    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)
    assert not compile_rep.passed


def test_multi_wave_merge_preserves_existing_seeds_yml_entries(tmp_path: Path) -> None:
    out1 = _convert_xml_to_dir(tmp_path, _build_flatfile_lookup_xml(), target_dialect="duckdb")
    dbt_dir: Path = out1["dbt_dir"]  # type: ignore[assignment]
    seeds_yml = dbt_dir / "seeds" / "fin_ref" / "_seeds.yml"
    assert "lkp_country_codes" in seeds_yml.read_text(encoding="utf-8")

    # Second wave emits a different seed in the same folder.
    xml2 = _build_flatfile_lookup_xml(lookup_table="currency_rates.csv")
    out2 = _convert_xml_to_dir(tmp_path, xml2, target_dialect="duckdb", dbt_dir=dbt_dir)
    assert out2["conv"].status == "CONVERTED"  # type: ignore[attr-defined]
    merged_doc = yaml.safe_load(seeds_yml.read_text(encoding="utf-8"))
    names = [s["name"] for s in merged_doc["seeds"]]
    assert names == ["lkp_country_codes", "lkp_currency_rates"]
    _, prov_diags = check_provenance_hashes(dbt_dir)
    assert not prov_diags


def test_write_emitted_files_never_overwrites_seed_csv_even_with_force(tmp_path: Path) -> None:
    rel = Path("seeds/sales/lkp_rates.csv")
    csv_path = tmp_path / rel
    csv_path.parent.mkdir(parents=True)
    csv_path.write_text("code,rate\nUSD,1.0\n", encoding="utf-8")

    ef = EmittedFile(relative_path=rel, content="code,rate\n", file_kind="seed_csv")
    summary = write_emitted_files(tmp_path, [ef], force=True)
    assert csv_path.read_text(encoding="utf-8") == "code,rate\nUSD,1.0\n"
    assert csv_path.resolve() in summary.preserved_seeds
    assert not summary.written
    assert any(d.code == "INF-SED-003" for d in summary.diagnostics)


def test_cli_end_to_end_convert_validate_dag_manifests_and_seed_preservation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    enable_test_trust(monkeypatch)
    xml_dir = tmp_path / "xml"
    xml_dir.mkdir()
    (xml_dir / "wf_ff_lkp.xml").write_text(_build_flatfile_lookup_xml(), encoding="utf-8")
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    def _run_cli(argv: list[str]) -> tuple[int, dict[str, object]]:
        rc = cli_main([*argv, "--format", "json"])
        out_text = capsys.readouterr().out
        data = json.loads(out_text) if out_text.strip().startswith("{") else {}
        return rc, data

    rc, out = _run_cli(
        [
            "ingest",
            "--input",
            str(xml_dir),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc == 0, out

    rc, out = _run_cli(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc == 0, out

    rc = cli_approve(
        cli_main,
        ["approve", "--proposal", str(prop_dir), "--state-db", str(state_db)],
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

    seed_csv = dbt_dir / "seeds" / "fin_ref" / "lkp_country_codes.csv"
    assert seed_csv.read_text(encoding="utf-8") == "country_cd,country_name,fx_rate\n"

    val_argv = [
        "validate",
        "--dbt-dir",
        str(dbt_dir),
        "--ir-dir",
        str(ir_dir),
        "--proposal",
        str(prop_dir),
        "--target-dialect",
        "duckdb",
        "--offline-stubs",
        "--dbt-compile",
        "--state-db",
        str(state_db),
    ]
    rc, out = _run_cli(val_argv)
    assert rc == 0, out

    # Real dbt target/manifest.json produced by validate --dbt-compile slices cleanly
    # when a mart model references a flat-file lookup seed.
    rc, out = _run_cli(["dag-manifests", "--dbt-dir", str(dbt_dir)])
    assert rc == 0, out
    assert out.get("blocked_groups") == 0, out

    # Populate user rows, re-run convert --force, and verify exit 0 + CSV preserved + validate 0.
    user_csv = "country_cd,country_name,fx_rate\nUS,United States,1.0000\n"
    seed_csv.write_text(user_csv, encoding="utf-8")
    rc, out = _run_cli([*conv_argv, "--force"])
    assert rc == 0, out
    assert seed_csv.read_text(encoding="utf-8") == user_csv

    rc, out = _run_cli(val_argv)
    assert rc == 0, out
