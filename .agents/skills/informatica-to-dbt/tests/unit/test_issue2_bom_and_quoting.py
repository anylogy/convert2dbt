from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml
from lxml import etree

from inf2dbt.convert.dbt_emitter import escaped_jinja_diagnostics, write_emitted_files
from inf2dbt.convert.dbt_packages import install_vendored_packages
from inf2dbt.convert.deterministic import (
    _RESERVED_CTE_NAMES,
    DeterministicConversionEngine,
    _sql_ident,
    emit_project_scaffolding,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import (
    LoadedXml,
    load_powermart_xml,
    normalize_text,
    strip_embedded_bom,
)
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ErrorKind, ErrorSeverity
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import run_dbt_compile, run_offline_duckdb_explain
from inf2dbt.validate.static_validator import validate_emitted_files


def _build_bank_feed_xml(
    *,
    bom_prefix: str = "\ufeff",
    encoding: str = "UTF-8",
    source_filter: str = "",
) -> str:
    sq_filter_attr = (
        f'<TABLEATTRIBUTE NAME="Source Filter" VALUE="{source_filter}"/>'
        if source_filter
        else ""
    )
    acct = f"{bom_prefix}ACCOUNT_ID"
    return f"""<?xml version="1.0" encoding="{encoding}"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="BANK_FEED" DATABASETYPE="Flat File" DBDNAME="FLAT_FIN">
        <FLATFILE DELIMITED="YES" CODEPAGE="UTF-8"/>
        <SOURCEFIELD NAME="{acct}" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="Credit/Debit" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="Post Date" DATATYPE="date/time" PRECISION="29" SCALE="9"/>
        <SOURCEFIELD NAME="DATE" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="USER" DATATYPE="string" PRECISION="50" SCALE="0"/>
        <SOURCEFIELD NAME="TIME" DATATYPE="string" PRECISION="12" SCALE="0"/>
        <SOURCEFIELD NAME="1ST_AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
        <SOURCEFIELD NAME="_RAW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="COL_" DATATYPE="string" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="DIM_LEDGER" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ACCOUNT_ID" DATATYPE="varchar2" PRECISION="20" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="CREDIT_DEBIT" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="POST_DATE" DATATYPE="date" PRECISION="29" SCALE="9"/>
        <TARGETFIELD NAME="TX_DATE" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="CREATED_BY" DATATYPE="varchar2" PRECISION="50" SCALE="0"/>
        <TARGETFIELD NAME="TX_TIME" DATATYPE="varchar2" PRECISION="12" SCALE="0"/>
        <TARGETFIELD NAME="FIRST_AMOUNT" DATATYPE="number" PRECISION="12" SCALE="2"/>
        <TARGETFIELD NAME="RAW_ID" DATATYPE="number" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="COL_VAL" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_bank_feed">
        <TRANSFORMATION NAME="SQ_BANK" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="{acct}" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Post Date" DATATYPE="date/time" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="USER" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="1ST_AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="_RAW_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="COL_" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          {sq_filter_attr}
        </TRANSFORMATION>
        <TRANSFORMATION NAME="FILTER" TYPE="Filter">
          <TRANSFORMFIELD NAME="{acct}" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Post Date" DATATYPE="date/time" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="USER" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="1ST_AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="_RAW_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="COL_" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Filter Condition" VALUE="NOT ISNULL({acct})"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="CHECK" TYPE="Expression">
          <TRANSFORMFIELD NAME="{acct}" DATATYPE="string" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="O_ACCT" DATATYPE="string" PORTTYPE="OUTPUT"
                          EXPRESSION="IIF(ISNULL({acct}), 'UNKNOWN', LTRIM({acct}))"/>
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Post Date" DATATYPE="date/time" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="USER" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="1ST_AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="_RAW_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="COL_" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="JOIN" TYPE="Expression">
          <TRANSFORMFIELD NAME="O_ACCT" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Post Date" DATATYPE="date/time" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="USER" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="1ST_AMOUNT" DATATYPE="decimal" PRECISION="12" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="_RAW_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="COL_" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="BANK_FEED" TRANSFORMATION_NAME="BANK_FEED"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_BANK" TRANSFORMATION_NAME="SQ_BANK"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="BANK_FEED"/>
        </INSTANCE>
        <INSTANCE NAME="FILTER" TRANSFORMATION_NAME="FILTER"
                  TRANSFORMATION_TYPE="Filter" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="CHECK" TRANSFORMATION_NAME="CHECK"
                  TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="JOIN" TRANSFORMATION_NAME="JOIN"
                  TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="DIM_LEDGER" TRANSFORMATION_NAME="DIM_LEDGER"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="{acct}"
                   TOINSTANCE="SQ_BANK" TOFIELD="{acct}"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="Credit/Debit"
                   TOINSTANCE="SQ_BANK" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="Post Date"
                   TOINSTANCE="SQ_BANK" TOFIELD="Post Date"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="DATE"
                   TOINSTANCE="SQ_BANK" TOFIELD="DATE"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="USER"
                   TOINSTANCE="SQ_BANK" TOFIELD="USER"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="TIME"
                   TOINSTANCE="SQ_BANK" TOFIELD="TIME"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="1ST_AMOUNT"
                   TOINSTANCE="SQ_BANK" TOFIELD="1ST_AMOUNT"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="_RAW_ID"
                   TOINSTANCE="SQ_BANK" TOFIELD="_RAW_ID"/>
        <CONNECTOR FROMINSTANCE="BANK_FEED" FROMFIELD="COL_"
                   TOINSTANCE="SQ_BANK" TOFIELD="COL_"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="{acct}"
                   TOINSTANCE="FILTER" TOFIELD="{acct}"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="Credit/Debit"
                   TOINSTANCE="FILTER" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="Post Date"
                   TOINSTANCE="FILTER" TOFIELD="Post Date"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="DATE"
                   TOINSTANCE="FILTER" TOFIELD="DATE"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="USER"
                   TOINSTANCE="FILTER" TOFIELD="USER"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="TIME"
                   TOINSTANCE="FILTER" TOFIELD="TIME"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="1ST_AMOUNT"
                   TOINSTANCE="FILTER" TOFIELD="1ST_AMOUNT"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="_RAW_ID"
                   TOINSTANCE="FILTER" TOFIELD="_RAW_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_BANK" FROMFIELD="COL_"
                   TOINSTANCE="FILTER" TOFIELD="COL_"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="{acct}"
                   TOINSTANCE="CHECK" TOFIELD="{acct}"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="Credit/Debit"
                   TOINSTANCE="CHECK" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="Post Date"
                   TOINSTANCE="CHECK" TOFIELD="Post Date"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="DATE"
                   TOINSTANCE="CHECK" TOFIELD="DATE"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="USER"
                   TOINSTANCE="CHECK" TOFIELD="USER"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="TIME"
                   TOINSTANCE="CHECK" TOFIELD="TIME"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="1ST_AMOUNT"
                   TOINSTANCE="CHECK" TOFIELD="1ST_AMOUNT"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="_RAW_ID"
                   TOINSTANCE="CHECK" TOFIELD="_RAW_ID"/>
        <CONNECTOR FROMINSTANCE="FILTER" FROMFIELD="COL_"
                   TOINSTANCE="CHECK" TOFIELD="COL_"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="O_ACCT"
                   TOINSTANCE="JOIN" TOFIELD="O_ACCT"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="Credit/Debit"
                   TOINSTANCE="JOIN" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="Post Date"
                   TOINSTANCE="JOIN" TOFIELD="Post Date"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="DATE"
                   TOINSTANCE="JOIN" TOFIELD="DATE"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="USER"
                   TOINSTANCE="JOIN" TOFIELD="USER"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="TIME"
                   TOINSTANCE="JOIN" TOFIELD="TIME"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="1ST_AMOUNT"
                   TOINSTANCE="JOIN" TOFIELD="1ST_AMOUNT"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="_RAW_ID"
                   TOINSTANCE="JOIN" TOFIELD="_RAW_ID"/>
        <CONNECTOR FROMINSTANCE="CHECK" FROMFIELD="COL_"
                   TOINSTANCE="JOIN" TOFIELD="COL_"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="O_ACCT"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="ACCOUNT_ID"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="Credit/Debit"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="CREDIT_DEBIT"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="Post Date"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="POST_DATE"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="DATE"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="TX_DATE"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="USER"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="CREATED_BY"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="TIME"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="TX_TIME"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="1ST_AMOUNT"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="FIRST_AMOUNT"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="_RAW_ID"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="RAW_ID"/>
        <CONNECTOR FROMINSTANCE="JOIN" FROMFIELD="COL_"
                   TOINSTANCE="DIM_LEDGER" TOFIELD="COL_VAL"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def test_strip_embedded_bom_and_normalize_text() -> None:
    assert strip_embedded_bom("\ufeffACCOUNT_ID") == "ACCOUNT_ID"
    assert strip_embedded_bom("\u00ef\u00bb\u00bfACCOUNT_ID") == "ACCOUNT_ID"
    assert (
        strip_embedded_bom("IIF(ISNULL(\ufeffID), '', LTRIM(\u00ef\u00bb\u00bfID))")
        == "IIF(ISNULL(ID), '', LTRIM(ID))"
    )
    assert normalize_text("\ufeffA\r\n\u00ef\u00bb\u00bfB\r") == "A\nB\n"


def test_utf8_and_cp1252_embedded_boms_stripped_with_warning(tmp_path: Path) -> None:
    utf8_path = tmp_path / "utf8_bom_attr.xml"
    utf8_path.write_text(_build_bank_feed_xml(bom_prefix="&#xFEFF;"), encoding="utf-8")

    loaded = load_powermart_xml(utf8_path)
    bom_diags = [d for d in loaded.diagnostics if d.code == "INF-ING-020"]
    assert len(bom_diags) == 1
    assert bom_diags[0].kind == ErrorKind.INGESTION
    assert bom_diags[0].severity == ErrorSeverity.WARNING

    bundle = split_powermart_xml(loaded)
    assert len([d for d in bundle.diagnostics if d.code == "INF-ING-020"]) == 1
    corpus = normalize_bundles([bundle])
    m = corpus.mappings[0]
    for node in m.nodes:
        for port in node.ports:
            assert "\ufeff" not in port.name
            assert "\u00ef\u00bb\u00bf" not in port.name
            if port.expression:
                assert "\ufeff" not in port.expression
                assert "\u00ef\u00bb\u00bf" not in port.expression
        for val in node.attributes.values():
            assert "\ufeff" not in val
            assert "\u00ef\u00bb\u00bf" not in val
    for conn in m.connectors:
        assert "\ufeff" not in conn.from_field and "\ufeff" not in conn.to_field

    cp1252_path = tmp_path / "cp1252_bom_attr.xml"
    cp1252_text = _build_bank_feed_xml(
        bom_prefix="\u00ef\u00bb\u00bf", encoding="Windows-1252"
    )
    cp1252_path.write_bytes(cp1252_text.encode("cp1252"))

    loaded_cp = load_powermart_xml(cp1252_path)
    assert loaded_cp.fallback_used is False
    assert [d.code for d in loaded_cp.diagnostics] == ["INF-ING-020"]
    corpus_cp = normalize_bundles([split_powermart_xml(loaded_cp)])
    src_ports = [
        p.name
        for n in corpus_cp.mappings[0].nodes
        if n.node_type == "Source Definition"
        for p in n.ports
    ]
    assert src_ports[0] == "ACCOUNT_ID"
    check_node = next(n for n in corpus_cp.mappings[0].nodes if n.instance_name == "CHECK")
    o_acct = next(p for p in check_node.ports if p.name == "O_ACCT")
    assert o_acct.expression == "IIF(ISNULL(ACCOUNT_ID), 'UNKNOWN', LTRIM(ACCOUNT_ID))"


def test_encoding_fallback_with_file_and_attribute_boms(tmp_path: Path) -> None:
    xml_bytes = (
        b"\xef\xbb\xbf"
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b"<POWERMART><!-- caf\xe9 -->"
        b'<REPOSITORY NAME="R1"><FOLDER NAME="F1">'
        b'<SOURCE NAME="S1" DATABASETYPE="Flat File">'
        b'<SOURCEFIELD NAME="\xef\xbb\xbfCOL1" DATATYPE="string" PRECISION="10"/>'
        b"</SOURCE></FOLDER></REPOSITORY></POWERMART>"
    )
    bad = tmp_path / "fallback_bom.xml"
    bad.write_bytes(xml_bytes)

    loaded = load_powermart_xml(bad)
    assert loaded.fallback_used is True
    assert [d.code for d in loaded.diagnostics] == ["INF-ING-001", "INF-ING-020"]
    sf = loaded.root.find(".//SOURCEFIELD")
    assert sf is not None
    assert sf.attrib["NAME"] == "COL1"


def test_split_powermart_xml_sanitizes_direct_loaded_xml(tmp_path: Path) -> None:
    raw = (
        '<POWERMART><REPOSITORY NAME="R1"><FOLDER NAME="F1">'
        '<SOURCE NAME="S1" DATABASETYPE="Flat File">'
        '<SOURCEFIELD NAME="\u00ef\u00bb\u00bfID" DATATYPE="string" PRECISION="10"/>'
        "</SOURCE></FOLDER></REPOSITORY></POWERMART>"
    )
    loaded = LoadedXml(
        path=tmp_path / "direct.xml",
        sha256="0" * 64,
        detected_encoding="UTF-8",
        fallback_used=False,
        root=etree.fromstring(raw.encode("utf-8")),
    )
    bundle = split_powermart_xml(loaded)
    assert [d.code for d in bundle.diagnostics] == ["INF-ING-020"]
    assert bundle.folders["F1"].sources["S1"].ports[0].name == "ID"


def test_reserved_cte_names_cover_standard_sql_keywords_without_false_positives() -> None:
    required_reserved = {
        "select",
        "from",
        "where",
        "group",
        "order",
        "union",
        "table",
        "values",
        "date",
        "time",
        "user",
        "filter",
        "join",
        "check",
        "case",
        "default",
        "distinct",
        "except",
        "exists",
        "fetch",
        "having",
        "index",
        "insert",
        "intersect",
        "lateral",
        "level",
        "limit",
        "merge",
        "primary",
        "qualify",
        "returning",
        "start",
        "timestamp",
        "unique",
        "update",
        "window",
        "with",
    }
    assert required_reserved.issubset(_RESERVED_CTE_NAMES)
    for kw in required_reserved:
        assert _sql_ident(kw) == f"cte_{kw}"
        assert _sql_ident(kw.upper()) == f"cte_{kw}"

    ordinary_names = {
        "account_id",
        "action",
        "amount",
        "id",
        "input",
        "name",
        "output",
        "salary",
        "state",
        "status",
    }
    assert ordinary_names.isdisjoint(_RESERVED_CTE_NAMES)
    for name in ordinary_names:
        assert _sql_ident(name) == name


@pytest.mark.parametrize(
    ("dialect", "quote_open", "quote_close"),
    [
        ("duckdb", '"', '"'),
        ("oracle", '"', '"'),
        ("postgres", '"', '"'),
        ("trino", '"', '"'),
        ("teradata", '"', '"'),
        ("spark", "`", "`"),
        ("tsql", "[", "]"),
    ],
)
def test_special_and_reserved_source_columns_across_dialects(
    tmp_path: Path,
    dialect: str,
    quote_open: str,
    quote_close: str,
) -> None:
    xml_path = tmp_path / f"bank_{dialect}.xml"
    xml_path.write_text(
        _build_bank_feed_xml(
            bom_prefix="\ufeff",
            source_filter="&quot;Credit/Debit&quot; = 'C'",
        ),
        encoding="utf-8",
    )
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(target_dialect=dialect, schema_freeze=True, packages_mode="local")
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, dialect, cfg)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    scaff = emit_project_scaffolding(
        [prop], corpus.mappings, target_dialect=dialect, project_config=cfg
    )
    all_files = scaff + res.files

    sources_ef = next(f for f in all_files if f.relative_path.name == "_flat_fin__sources.yml")
    sources_doc = yaml.safe_load(sources_ef.content)
    cols = sources_doc["sources"][0]["tables"][0]["columns"]
    cols_by_name = {c["name"]: c for c in cols}
    assert "account_id" in cols_by_name and "quote" not in cols_by_name["account_id"]
    for phys_name in (
        "Credit/Debit",
        "Post Date",
        "DATE",
        "USER",
        "TIME",
        "1ST_AMOUNT",
        "_RAW_ID",
        "COL_",
    ):
        assert phys_name in cols_by_name, (dialect, cols_by_name)
        assert cols_by_name[phys_name].get("quote") is True

    stg_ef = next(f for f in all_files if f.relative_path.name == "stg_flat_fin__bank_feed.sql")
    for phys_name, alias in (
        ("Credit/Debit", "credit_debit"),
        ("Post Date", "post_date"),
        ("DATE", "cte_date"),
        ("USER", "cte_user"),
        ("TIME", "cte_time"),
        ("1ST_AMOUNT", "t_1st_amount"),
        ("_RAW_ID", "raw_id"),
        ("COL_", "col"),
    ):
        expected_proj = f"{quote_open}{phys_name}{quote_close} as {alias}"
        assert expected_proj in stg_ef.content, (dialect, expected_proj, stg_ef.content)

    mart_ef = next(f for f in all_files if f.relative_path.name == "dim_ledger.sql")
    assert "cte_filter as (" in mart_ef.content
    assert "cte_check as (" in mart_ef.content
    assert "cte_join as (" in mart_ef.content
    assert "\ufeff" not in mart_ef.content
    assert "where credit_debit = 'c'" in mart_ef.content.lower()

    static_rep = validate_emitted_files(
        all_files, target_dialect=dialect, mappings=corpus.mappings, schema_freeze=True
    )
    assert static_rep.passed is True, (dialect, [d.message for d in static_rep.diagnostics])

    dbt_dir = tmp_path / f"dbt_{dialect}"
    write_emitted_files(dbt_dir, all_files)
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert explain_rep.passed is True, (dialect, [d.message for d in explain_rep.diagnostics])
    assert explain_rep.models_explained == explain_rep.models_total == 2


def test_direct_source_read_and_lookup_special_columns_and_bom_condition(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="RAW_TX" DATABASETYPE="Flat File" DBDNAME="FLAT_FIN">
        <FLATFILE DELIMITED="YES" CODEPAGE="UTF-8"/>
        <SOURCEFIELD NAME="&#xFEFF;TX_ID" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="Credit/Debit" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="DATE" DATATYPE="string" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="FCT_TX" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="TX_ID" DATATYPE="varchar2" PRECISION="20" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="CREDIT_DEBIT" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="RATE_DESC" DATATYPE="varchar2" PRECISION="50" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_tx_lkp">
        <TRANSFORMATION NAME="SQ_TX" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="&#xFEFF;TX_ID" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="USER" TYPE="Lookup Procedure">
          <TRANSFORMFIELD NAME="IN_DATE" DATATYPE="string" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="DATE" DATATYPE="string" PORTTYPE="LOOKUP/OUTPUT"/>
          <TRANSFORMFIELD NAME="Rate/Code" DATATYPE="string" PORTTYPE="LOOKUP/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Lookup table name" VALUE="REF_RATES"/>
          <TABLEATTRIBUTE NAME="Lookup condition" VALUE="DATE = IN_DATE"/>
          <TABLEATTRIBUTE NAME="Lookup policy on multiple match" VALUE="Use First Value"/>
        </TRANSFORMATION>
        <INSTANCE NAME="RAW_TX" TRANSFORMATION_NAME="RAW_TX"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_TX" TRANSFORMATION_NAME="SQ_TX"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="RAW_TX"/>
        </INSTANCE>
        <INSTANCE NAME="USER" TRANSFORMATION_NAME="USER"
                  TRANSFORMATION_TYPE="Lookup Procedure" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FCT_TX" TRANSFORMATION_NAME="FCT_TX"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="RAW_TX" FROMFIELD="&#xFEFF;TX_ID"
                   TOINSTANCE="SQ_TX" TOFIELD="&#xFEFF;TX_ID"/>
        <CONNECTOR FROMINSTANCE="RAW_TX" FROMFIELD="Credit/Debit"
                   TOINSTANCE="SQ_TX" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="RAW_TX" FROMFIELD="DATE"
                   TOINSTANCE="SQ_TX" TOFIELD="DATE"/>
        <CONNECTOR FROMINSTANCE="SQ_TX" FROMFIELD="DATE"
                   TOINSTANCE="USER" TOFIELD="IN_DATE"/>
        <CONNECTOR FROMINSTANCE="SQ_TX" FROMFIELD="&#xFEFF;TX_ID"
                   TOINSTANCE="FCT_TX" TOFIELD="TX_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_TX" FROMFIELD="Credit/Debit"
                   TOINSTANCE="FCT_TX" TOFIELD="CREDIT_DEBIT"/>
        <CONNECTOR FROMINSTANCE="USER" FROMFIELD="Rate/Code"
                   TOINSTANCE="FCT_TX" TOFIELD="RATE_DESC"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "lkp_special.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    # Remove staging model to also exercise direct SQ -> {{ source(...) }} quoting.
    direct_prop = prop.model_copy(
        update={"models": [m for m in prop.models if m.layer != "staging"]}
    )
    cfg = ProjectConfig(target_dialect="duckdb", schema_freeze=True, packages_mode="local")
    res = DeterministicConversionEngine().convert(corpus.mappings[0], direct_prop, "duckdb", cfg)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    mart_ef = next(f for f in res.files if f.relative_path.name == "fct_tx.sql")
    assert '"Credit/Debit" as credit_debit' in mart_ef.content
    assert '"DATE" as cte_date' in mart_ef.content
    assert '"Rate/Code" as rate_code' in mart_ef.content
    assert "cte_user as (" in mart_ef.content

    scaff = emit_project_scaffolding(
        [direct_prop],
        corpus.mappings,
        target_dialect="duckdb",
        project_config=cfg,
        referenced_sources=[("flat_fin", "raw_tx"), ("fin", "ref_rates")],
    )
    all_files = scaff + res.files
    ref_sources = next(f for f in scaff if f.relative_path.name == "_fin__sources.yml")
    ref_doc = yaml.safe_load(ref_sources.content)
    ref_cols = {c["name"]: c for c in ref_doc["sources"][0]["tables"][0]["columns"]}
    assert ref_cols["Rate/Code"].get("quote") is True
    assert ref_cols["DATE"].get("quote") is True

    dbt_dir = tmp_path / "dbt_direct"
    write_emitted_files(dbt_dir, all_files)
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert explain_rep.passed is True, [d.message for d in explain_rep.diagnostics]


def test_source_column_collision_fails_closed(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="DUP_FEED" DATABASETYPE="Flat File" DBDNAME="FLAT_FIN">
        <FLATFILE DELIMITED="YES" CODEPAGE="UTF-8"/>
        <SOURCEFIELD NAME="Credit/Debit" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="Credit_Debit" DATATYPE="string" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_DUP" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="CD_A" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_dup">
        <TRANSFORMATION NAME="SQ_DUP" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="Credit/Debit" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="DUP_FEED" TRANSFORMATION_NAME="DUP_FEED"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_DUP" TRANSFORMATION_NAME="SQ_DUP"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="DUP_FEED"/>
        </INSTANCE>
        <INSTANCE NAME="TGT_DUP" TRANSFORMATION_NAME="TGT_DUP"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="DUP_FEED" FROMFIELD="Credit/Debit"
                   TOINSTANCE="SQ_DUP" TOFIELD="Credit/Debit"/>
        <CONNECTOR FROMINSTANCE="SQ_DUP" FROMFIELD="Credit/Debit"
                   TOINSTANCE="TGT_DUP" TOFIELD="CD_A"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "dup.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(target_dialect="duckdb", schema_freeze=True, packages_mode="local")
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, "duckdb", cfg)
    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "collide on normalized SQL identifier" in d.message
        for d in res.diagnostics
    )
    stg_ef = next(f for f in res.files if f.relative_path.name == "stg_flat_fin__dup_feed.sql")
    assert "TODO(inf2dbt): INF-GEN-006" in stg_ef.content


def test_special_column_with_embedded_quote_and_jinja_delimiters_is_safe(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="ADV_FEED" DATABASETYPE="Flat File" DBDNAME="FLAT_FIN">
        <FLATFILE DELIMITED="YES" CODEPAGE="UTF-8"/>
        <SOURCEFIELD NAME="A&quot;B" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="C/{{ run_query('drop table x') }}" DATATYPE="string" PRECISION="10"/>
      </SOURCE>
      <TARGET NAME="TGT_ADV" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="A_B" DATATYPE="varchar2" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_adv">
        <TRANSFORMATION NAME="SQ_ADV" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="A&quot;B" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="ADV_FEED" TRANSFORMATION_NAME="ADV_FEED"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ADV" TRANSFORMATION_NAME="SQ_ADV"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="ADV_FEED"/>
        </INSTANCE>
        <INSTANCE NAME="TGT_ADV" TRANSFORMATION_NAME="TGT_ADV"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="ADV_FEED" FROMFIELD="A&quot;B"
                   TOINSTANCE="SQ_ADV" TOFIELD="A&quot;B"/>
        <CONNECTOR FROMINSTANCE="SQ_ADV" FROMFIELD="A&quot;B"
                   TOINSTANCE="TGT_ADV" TOFIELD="A_B"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "adv.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(target_dialect="duckdb", schema_freeze=True, packages_mode="local")
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, "duckdb", cfg)
    scaff = emit_project_scaffolding(
        [prop], corpus.mappings, target_dialect="duckdb", project_config=cfg
    )
    stg_ef = next(f for f in res.files if f.relative_path.name == "stg_flat_fin__adv_feed.sql")
    assert '"A""B" as a_b' in stg_ef.content
    assert "{{ run_query" not in stg_ef.content
    sec_diags = escaped_jinja_diagnostics(scaff + res.files, source_artifact="m_adv")
    assert any(d.code == "INF-SEC-005" for d in sec_diags)


def test_end_to_end_bom_special_columns_and_reserved_ctes_pass_dbt_compile_and_duckdb_exec(
    tmp_path: Path,
) -> None:
    xml_path = tmp_path / "bank_e2e.xml"
    xml_path.write_text(_build_bank_feed_xml(bom_prefix="\ufeff"), encoding="utf-8")

    loaded = load_powermart_xml(xml_path)
    assert [d.code for d in loaded.diagnostics] == ["INF-ING-020"]
    corpus = normalize_bundles([split_powermart_xml(loaded)])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(target_dialect="duckdb", schema_freeze=True, packages_mode="local")

    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, "duckdb", cfg)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    scaff = emit_project_scaffolding(
        [prop], corpus.mappings, target_dialect="duckdb", project_config=cfg
    )
    all_files = scaff + res.files

    dbt_dir = tmp_path / "dbt_e2e"
    write_emitted_files(dbt_dir, all_files)
    install_vendored_packages(dbt_dir)

    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert explain_rep.passed is True, [d.message for d in explain_rep.diagnostics]
    assert explain_rep.models_explained == explain_rep.models_total == 2

    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True, timeout_s=300)
    assert compile_rep.passed is True, [d.message for d in compile_rep.diagnostics]

    compiled_stg = next(
        (dbt_dir / "target" / "compiled").rglob("stg_flat_fin__bank_feed.sql")
    ).read_text(encoding="utf-8")
    compiled_mart = next(
        (dbt_dir / "target" / "compiled").rglob("dim_ledger.sql")
    ).read_text(encoding="utf-8")

    con = duckdb.connect(str(tmp_path / "offline.duckdb"))
    try:
        con.execute('CREATE SCHEMA IF NOT EXISTS "flat_fin"')
        con.execute('CREATE SCHEMA IF NOT EXISTS "main"')
        con.execute('CREATE SCHEMA IF NOT EXISTS "main_staging"')
        con.execute(
            'CREATE TABLE "flat_fin"."BANK_FEED" ('
            '"account_id" VARCHAR, '
            '"Credit/Debit" VARCHAR, '
            '"Post Date" TIMESTAMP, '
            '"DATE" VARCHAR, '
            '"USER" VARCHAR, '
            '"TIME" VARCHAR, '
            '"1ST_AMOUNT" DECIMAL(12, 2), '
            '"_RAW_ID" INTEGER, '
            '"COL_" VARCHAR)'
        )
        con.execute(
            """INSERT INTO "flat_fin"."BANK_FEED" VALUES
            ('  ACCT01', 'Credit', TIMESTAMP '2026-01-15 10:00:00', '2026-01-15', 'alice',
             '10:00:00', 125.50, 7, 'ok'),
            (NULL, 'Debit', TIMESTAMP '2026-01-16 11:00:00', '2026-01-16', 'bob',
             '11:00:00', 50.00, 8, 'skip')
            """
        )
        con.execute(f'CREATE VIEW "main"."stg_flat_fin__bank_feed" AS {compiled_stg}')
        con.execute(f'CREATE VIEW "main_staging"."stg_flat_fin__bank_feed" AS {compiled_stg}')
        rows = con.execute(compiled_mart).fetchall()
    finally:
        con.close()

    assert len(rows) == 1
    acct_id, cd, post_dt, tx_date, created_by, tx_time, amt, raw_id, col_val = rows[0]
    assert acct_id == "ACCT01"
    assert cd == "Credit"
    assert str(post_dt).startswith("2026-01-15")
    assert tx_date == "2026-01-15"
    assert created_by == "alice"
    assert tx_time == "10:00:00"
    assert float(amt) == 125.50
    assert raw_id == 7
    assert col_val == "ok"
