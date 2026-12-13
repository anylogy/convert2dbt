from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import jinja2
import pytest
import toon_format
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.analyze.complexity import assess_mapping
from inf2dbt.cli import main
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, plan_workflow_hierarchy

REPO_ROOT = Path(__file__).resolve().parents[5]
UNION_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_union_ledger.xml"


def _p(
    name: str,
    ptype: str = "INPUT/OUTPUT",
    dt: str = "string",
    *,
    precision: int | None = 20,
    scale: int | None = 0,
    group_name: str | None = None,
    ref_field: str | None = None,
    expression: str | None = None,
) -> PortIR:
    return PortIR(
        name=name,
        datatype=dt,
        precision=precision,
        scale=scale,
        port_type=ptype,
        group_name=group_name,
        ref_field=ref_field,
        expression=expression,
    )


def _c(fi: str, ff: str, ti: str, tf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=fi, from_field=ff, to_instance=ti, to_field=tf)


def _convert(mapping: MappingIR, *, dialect: str = "duckdb"):
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_u")
    res = DeterministicConversionEngine().convert(
        mapping, prop, dialect, ProjectConfig(target_dialect=dialect)
    )
    mart = next(f for f in res.files if f.relative_path.parts[:2] == ("models", "marts"))
    return res, mart.content


def _render_dbt_sql(sql_text: str, *, ref_schema: str = "dbt_target") -> str:
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    return env.from_string(sql_text).render(
        config=lambda **_kw: "",
        source=lambda src, tbl: f"{src}.{tbl}",
        ref=lambda name: f"{ref_schema}.{name}",
        var=lambda _key, default=None: default,
        run_started_at="CURRENT_TIMESTAMP",
        is_incremental=lambda: False,
    ).strip()


def test_union_fixture_ingests_as_union_transformation_with_field_dependencies() -> None:
    assert UNION_FIXTURE.is_file()
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(UNION_FIXTURE))])
    assert len(corpus.mappings) == 1
    assert len(corpus.workflows) == 1
    assert corpus.diagnostics == []

    mapping = corpus.mappings[0]
    uni = next(n for n in mapping.nodes if n.instance_name == "UNI_LEDGER")
    assert uni.node_type == "Union Transformation"
    assert uni.attributes["template_name"] == "Union Transformation"
    assert uni.attributes["template_id"] == "303001"
    assert uni.attributes["group_type:OUTPUT"] == "OUTPUT"
    assert uni.attributes["group_type:GRP_BASE"] == "INPUT"
    assert uni.attributes["group_order:GRP_BASE"] == "2"
    assert uni.attributes["group_order:GRP_BONUS"] == "3"
    assert uni.attributes["group_order:GRP_CONTRACTOR"] == "4"
    assert uni.attributes["group_order:GRP_UNUSED"] == "5"

    ports = {p.name: p for p in uni.ports}
    assert ports["LEDGER_ID"].port_type == "OUTPUT"
    assert ports["LEDGER_ID"].group_name == "OUTPUT"
    assert ports["LEDGER_ID1"].port_type == "INPUT"
    assert ports["LEDGER_ID1"].group_name == "GRP_BASE"
    assert ports["LEDGER_ID1"].ref_field == "LEDGER_ID"
    assert ports["CTR_PARTY_CD"].group_name == "GRP_CONTRACTOR"
    assert ports["CTR_PARTY_CD"].ref_field == "PARTY_CODE"
    assert ports["CTR_NOTE"].group_name == "GRP_CONTRACTOR"
    assert ports["CTR_NOTE"].ref_field == "NOTE"

    assessment, diags = assess_mapping(mapping)
    assert assessment.route == "DETERMINISTIC"
    assert assessment.complexity == "MEDIUM"
    assert "UNION" in assessment.triggers
    assert "CUSTOM_TRANSFORMATION" not in assessment.triggers
    assert diags == []


def test_non_union_custom_transformation_still_fails_closed(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_cpp_custom">
        <TRANSFORMATION NAME="SQ_A" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="CT_PLUGIN" TYPE="Custom Transformation"
                        TEMPLATENAME="External Cpp Plugin">
          <TRANSFORMFIELD NAME="ID" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Module Identifier" VALUE="libmyplugin.so"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_A" TRANSFORMATION_NAME="SQ_A"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
        </INSTANCE>
        <INSTANCE NAME="CT_PLUGIN" TRANSFORMATION_NAME="CT_PLUGIN"
                  TRANSFORMATION_TYPE="Custom Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_A" TRANSFORMATION_NAME="TGT_A"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_A" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="ID" TOINSTANCE="CT_PLUGIN" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="CT_PLUGIN" FROMFIELD="ID" TOINSTANCE="TGT_A" TOFIELD="ID"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "custom_cpp.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    m = corpus.mappings[0]
    node = next(n for n in m.nodes if n.instance_name == "CT_PLUGIN")
    assert node.node_type == "Custom Transformation"

    assessment, adiags = assess_mapping(m)
    assert assessment.route == "MANUAL_REDESIGN"
    assert "CUSTOM_TRANSFORMATION" in assessment.triggers
    assert any(d.code == "INF-GEN-001" for d in adiags)

    res, _ = _convert(m)
    assert res.status == "PARTIAL"
    assert any(d.code == "INF-GEN-006" and "CT_PLUGIN" in d.message for d in res.diagnostics)


def test_reusable_union_and_pmunionfunc_fallback_ingest_cleanly(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_1" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_1" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <TRANSFORMATION NAME="UNI_REUSABLE" REUSABLE="YES" TYPE="Custom Transformation">
        <GROUP NAME="OUTPUT" ORDER="1" TYPE="OUTPUT"/>
        <GROUP NAME="G1" ORDER="2" TYPE="INPUT"/>
        <TRANSFORMFIELD NAME="ID" DATATYPE="decimal" PRECISION="10"
                        SCALE="0" GROUP="OUTPUT" PORTTYPE="OUTPUT"/>
        <TRANSFORMFIELD NAME="ID1" DATATYPE="decimal" PRECISION="10"
                        SCALE="0" GROUP="G1" PORTTYPE="INPUT"/>
        <TABLEATTRIBUTE NAME="Module Identifier" VALUE="pmunionfunc"/>
        <TABLEATTRIBUTE NAME="Function Identifier" VALUE="pmuniontransform"/>
        <FIELDDEPENDENCY INPUTFIELD="ID1" OUTPUTFIELD="ID"/>
      </TRANSFORMATION>
      <MAPPING NAME="m_reusable_uni">
        <TRANSFORMATION NAME="SQ_1" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_1" TRANSFORMATION_NAME="SRC_1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_1" TRANSFORMATION_NAME="SQ_1"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_1"/>
        </INSTANCE>
        <INSTANCE NAME="UNI_INST" REUSABLE="YES" TRANSFORMATION_NAME="UNI_REUSABLE"
                  TRANSFORMATION_TYPE="Custom Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_1" TRANSFORMATION_NAME="TGT_1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_1" FROMFIELD="ID" TOINSTANCE="SQ_1" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_1" FROMFIELD="ID" TOINSTANCE="UNI_INST" TOFIELD="ID1"/>
        <CONNECTOR FROMINSTANCE="UNI_INST" FROMFIELD="ID" TOINSTANCE="TGT_1" TOFIELD="ID"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "reusable_union.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    m = corpus.mappings[0]
    uni = next(n for n in m.nodes if n.instance_name == "UNI_INST")
    assert uni.node_type == "Union Transformation"
    assert uni.reusable is True
    res, sql = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "cast(id as decimal(10, 0)) as id" in sql.lower()


def test_union_fixture_end_to_end_dbt_compile_duckdb_execution_and_parity(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_duckdb"
    dbt_oracle_dir = tmp_path / "dbt_oracle"
    state_db = tmp_path / "state.db"
    duckdb_path = tmp_path / "union_parity.duckdb"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(UNION_FIXTURE),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--workflow",
                "wf_m_union_ledger",
                "--out-proposal",
                str(proposals_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    for prop_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(prop_file)

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(proposals_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(dbt_dir),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                "--state-db",
                str(state_db),
                "--format",
                "toon",
            ]
        )
        == 0
    )
    conv_out = toon_format.decode(capsys.readouterr().out)
    assert conv_out["status"] == "PASS"
    assert conv_out["conversions"][0]["status"] == "CONVERTED"

    assert (
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--schema-freeze",
                "true",
                "--dbt-compile",
                "--offline-stubs",
                "--state-db",
                str(state_db),
                "--format",
                "toon",
            ]
        )
        == 0
    )
    val_out = toon_format.decode(capsys.readouterr().out)
    assert val_out["status"] == "PASS"

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(proposals_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "oracle",
                "--dbt-dir",
                str(dbt_oracle_dir),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                "--state-db",
                str(tmp_path / "state_oracle.db"),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_oracle_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "oracle",
                "--schema-freeze",
                "true",
                "--state-db",
                str(tmp_path / "state_oracle.db"),
            ]
        )
        == 0
    )
    capsys.readouterr()

    mart_sql_raw = (
        dbt_dir / "models/marts/finance_union/tgt_ledger_entries.sql"
    ).read_text(encoding="utf-8")
    low_sql = mart_sql_raw.lower()
    uni_sql = low_sql.split("uni_ledger as (", 1)[1]
    assert uni_sql.count("union all") == 2
    assert uni_sql.count("from exp_payroll_legs") == 2
    assert uni_sql.count("from exp_contractor") == 1
    assert (
        uni_sql.index("o_base_type")
        < uni_sql.index("o_bonus_type")
        < uni_sql.index("o_entry_type")
    )

    con = duckdb.connect(str(duckdb_path))
    con.execute("CREATE SCHEMA fin; CREATE SCHEMA dbt_target; CREATE SCHEMA legacy;")
    con.execute(
        """
        CREATE TABLE fin.payroll_txn AS
        SELECT * FROM (VALUES
            (CAST(101 AS DECIMAL(10,0)), 'E001', CAST(5000.00 AS DECIMAL(12,2)),
             CAST(1000.00 AS DECIMAL(12,2)), TIMESTAMP '2024-06-01 00:00:00'),
            (CAST(102 AS DECIMAL(10,0)), 'E002', CAST(6200.50 AS DECIMAL(12,2)),
             CAST(500.00 AS DECIMAL(12,2)), TIMESTAMP '2024-06-02 00:00:00')
        ) t(txn_id, emp_code, base_amt, bonus_amt, txn_date)
        """
    )
    con.execute(
        """
        CREATE TABLE fin.contractor_inv AS
        SELECT * FROM (VALUES
            (CAST(201 AS DECIMAL(10,0)), 'V001', CAST(1500.00 AS DECIMAL(12,2)),
             TIMESTAMP '2024-06-03 00:00:00'),
            (CAST(202 AS DECIMAL(10,0)), 'V002', CAST(2750.25 AS DECIMAL(12,2)),
             TIMESTAMP '2024-06-04 00:00:00')
        ) t(inv_id, vendor_code, inv_amt, inv_date)
        """
    )

    stg_payroll = _render_dbt_sql(
        (dbt_dir / "models/staging/fin/stg_fin__payroll_txn.sql").read_text(encoding="utf-8")
    )
    stg_contractor = _render_dbt_sql(
        (dbt_dir / "models/staging/fin/stg_fin__contractor_inv.sql").read_text(encoding="utf-8")
    )
    mart_sql = _render_dbt_sql(mart_sql_raw)

    con.execute(f"CREATE VIEW dbt_target.stg_fin__payroll_txn AS {stg_payroll}")
    con.execute(f"CREATE VIEW dbt_target.stg_fin__contractor_inv AS {stg_contractor}")
    con.execute(f"CREATE TABLE dbt_target.tgt_ledger_entries AS {mart_sql}")

    actual_rows = con.execute(
        """
        SELECT ledger_id, party_code, entry_type, amount, entry_date, note
        FROM dbt_target.tgt_ledger_entries
        ORDER BY ledger_id, entry_type
        """
    ).fetchall()
    expected_rows = [
        (Decimal("101"), "E001", "BASE", Decimal("5000.00"), datetime(2024, 6, 1), "REGULAR_PAY"),
        (Decimal("101"), "E001", "BONUS", Decimal("1100.00"), datetime(2024, 6, 1), "BONUS_PAY"),
        (Decimal("102"), "E002", "BASE", Decimal("6200.50"), datetime(2024, 6, 2), "REGULAR_PAY"),
        (Decimal("102"), "E002", "BONUS", Decimal("550.00"), datetime(2024, 6, 2), "BONUS_PAY"),
        (Decimal("201"), "V001", "CONTRACTOR", Decimal("1500.00"), datetime(2024, 6, 3), None),
        (Decimal("202"), "V002", "CONTRACTOR", Decimal("2750.25"), datetime(2024, 6, 4), None),
    ]
    assert actual_rows == expected_rows

    con.execute(
        """
        CREATE TABLE legacy.tgt_ledger_entries AS
        SELECT
            CAST(txn_id AS DECIMAL(10, 0)) AS ledger_id,
            CAST(emp_code AS VARCHAR) AS party_code,
            CAST('BASE' AS VARCHAR) AS entry_type,
            CAST(base_amt AS DECIMAL(12, 2)) AS amount,
            CAST(txn_date AS TIMESTAMP) AS entry_date,
            CAST('REGULAR_PAY' AS VARCHAR) AS note
        FROM fin.payroll_txn
        UNION ALL
        SELECT
            CAST(txn_id AS DECIMAL(10, 0)) AS ledger_id,
            CAST(emp_code AS VARCHAR) AS party_code,
            CAST('BONUS' AS VARCHAR) AS entry_type,
            CAST(ROUND(bonus_amt * 1.1, 2) AS DECIMAL(12, 2)) AS amount,
            CAST(txn_date AS TIMESTAMP) AS entry_date,
            CAST('BONUS_PAY' AS VARCHAR) AS note
        FROM fin.payroll_txn
        UNION ALL
        SELECT
            CAST(inv_id AS DECIMAL(10, 0)) AS ledger_id,
            CAST(vendor_code AS VARCHAR) AS party_code,
            CAST('CONTRACTOR' AS VARCHAR) AS entry_type,
            CAST(inv_amt AS DECIMAL(12, 2)) AS amount,
            CAST(inv_date AS TIMESTAMP) AS entry_date,
            CAST(NULL AS VARCHAR) AS note
        FROM fin.contractor_inv
        """
    )
    con.close()

    recon_cfg = tmp_path / "reconcile.yml"
    recon_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(duckdb_path),
                "tables": [
                    {
                        "model_name": "tgt_ledger_entries",
                        "source_table": "legacy.tgt_ledger_entries",
                        "target_table": "dbt_target.tgt_ledger_entries",
                        "join_columns": ["ledger_id", "entry_type"],
                    }
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert (
        main(
            [
                "reconcile",
                "--config",
                str(recon_cfg),
                "--engine",
                "duckdb",
                "--tier",
                "all",
                "--state-db",
                str(state_db),
                "--format",
                "toon",
            ]
        )
        == 0
    )
    rec_out = toon_format.decode(capsys.readouterr().out)
    assert rec_out["status"] == "PASS"
    assert len(rec_out["reconciliations"]) == 4
    assert all(r["verdict"] == "PASS" for r in rec_out["reconciliations"])


def test_union_group_resolves_ancestor_bypass_passthrough_on_duckdb() -> None:
    src_a = NodeIR(
        instance_name="SRC_A",
        transformation_name="SRC_A",
        node_type="Source Definition",
        ports=[_p("ID", "OUTPUT", "integer"), _p("RAW_NOTE", "OUTPUT", "string")],
    )
    sq_a = NodeIR(
        instance_name="SQ_A",
        transformation_name="SQ_A",
        node_type="Source Qualifier",
        associated_sources=["SRC_A"],
        ports=[_p("ID", "INPUT/OUTPUT", "integer"), _p("RAW_NOTE", "INPUT/OUTPUT", "string")],
    )
    exp_a = NodeIR(
        instance_name="EXP_A",
        transformation_name="EXP_A",
        node_type="Expression",
        ports=[
            _p("ID", "INPUT", "integer"),
            _p("CALC_ID", "OUTPUT", "integer", expression="ID * 10"),
        ],
    )
    uni = NodeIR(
        instance_name="UNI_BYPASS",
        transformation_name="UNI_BYPASS",
        node_type="Union Transformation",
        attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
        ports=[
            _p("OUT_ID", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("OUT_NOTE", "OUTPUT", "string", group_name="OUTPUT"),
            _p("ID1", "INPUT", "integer", group_name="G1", ref_field="OUT_ID"),
            _p("NOTE1", "INPUT", "string", group_name="G1", ref_field="OUT_NOTE"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT_BYPASS",
        transformation_name="TGT_BYPASS",
        node_type="Target Definition",
        attributes={"Truncate target table option": "YES"},
        ports=[_p("OUT_ID", "INPUT", "integer"), _p("OUT_NOTE", "INPUT", "string")],
    )
    m = MappingIR(
        source_file="bypass.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_bypass",
        nodes=[src_a, sq_a, exp_a, uni, tgt],
        connectors=[
            _c("SRC_A", "ID", "SQ_A", "ID"),
            _c("SRC_A", "RAW_NOTE", "SQ_A", "RAW_NOTE"),
            _c("SQ_A", "ID", "EXP_A", "ID"),
            _c("EXP_A", "CALC_ID", "UNI_BYPASS", "ID1"),
            _c("SQ_A", "RAW_NOTE", "UNI_BYPASS", "NOTE1"),
            _c("UNI_BYPASS", "OUT_ID", "TGT_BYPASS", "OUT_ID"),
            _c("UNI_BYPASS", "OUT_NOTE", "TGT_BYPASS", "OUT_NOTE"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    con = duckdb.connect()
    con.execute("CREATE SCHEMA dbt_target")
    con.execute(
        "CREATE TABLE dbt_target.stg_f__src_a AS "
        "SELECT * FROM (VALUES (1, 'alpha'), (2, 'beta')) t(id, raw_note)"
    )
    rows = con.execute(_render_dbt_sql(sql)).fetchall()
    assert rows == [(10, "alpha"), (20, "beta")]


def test_router_groups_feeding_union_execute_correctly_on_duckdb() -> None:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[_p("ID", "OUTPUT", "integer"), _p("AMT", "OUTPUT", "integer")],
    )
    sq = NodeIR(
        instance_name="SQ",
        transformation_name="SQ",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_p("ID", "INPUT/OUTPUT", "integer"), _p("AMT", "INPUT/OUTPUT", "integer")],
    )
    rtr = NodeIR(
        instance_name="RTR",
        transformation_name="RTR",
        node_type="Router",
        attributes={"group_expression:HIGH": "AMT >= 100"},
        ports=[
            _p("ID", "INPUT", "integer", group_name="INPUT"),
            _p("AMT", "INPUT", "integer", group_name="INPUT"),
            _p("ID1", "OUTPUT", "integer", group_name="HIGH", ref_field="ID"),
            _p("AMT1", "OUTPUT", "integer", group_name="HIGH", ref_field="AMT"),
            _p("ID2", "OUTPUT", "integer", group_name="DEFAULT1", ref_field="ID"),
            _p("AMT2", "OUTPUT", "integer", group_name="DEFAULT1", ref_field="AMT"),
        ],
    )
    exp_hi = NodeIR(
        instance_name="EXP_HI",
        transformation_name="EXP_HI",
        node_type="Expression",
        ports=[
            _p("ID", "INPUT/OUTPUT", "integer"),
            _p("AMT", "INPUT", "integer"),
            _p("ADJ_AMT", "OUTPUT", "integer", expression="AMT + 50"),
        ],
    )
    uni = NodeIR(
        instance_name="UNI_RTR",
        transformation_name="UNI_RTR",
        node_type="Union Transformation",
        attributes={
            "group_type:OUTPUT": "OUTPUT",
            "group_type:G_HI": "INPUT",
            "group_order:G_HI": "2",
            "group_type:G_LO": "INPUT",
            "group_order:G_LO": "3",
        },
        ports=[
            _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("AMT", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("ID1", "INPUT", "integer", group_name="G_HI", ref_field="ID"),
            _p("AMT1", "INPUT", "integer", group_name="G_HI", ref_field="AMT"),
            _p("ID2", "INPUT", "integer", group_name="G_LO", ref_field="ID"),
            _p("AMT2", "INPUT", "integer", group_name="G_LO", ref_field="AMT"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT_RTR",
        transformation_name="TGT_RTR",
        node_type="Target Definition",
        attributes={"Truncate target table option": "YES"},
        ports=[_p("ID", "INPUT", "integer"), _p("AMT", "INPUT", "integer")],
    )
    m = MappingIR(
        source_file="rtr_uni.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_rtr_uni",
        nodes=[src, sq, rtr, exp_hi, uni, tgt],
        connectors=[
            _c("SRC", "ID", "SQ", "ID"),
            _c("SRC", "AMT", "SQ", "AMT"),
            _c("SQ", "ID", "RTR", "ID"),
            _c("SQ", "AMT", "RTR", "AMT"),
            _c("RTR", "ID1", "EXP_HI", "ID"),
            _c("RTR", "AMT1", "EXP_HI", "AMT"),
            _c("EXP_HI", "ID", "UNI_RTR", "ID1"),
            _c("EXP_HI", "ADJ_AMT", "UNI_RTR", "AMT1"),
            _c("RTR", "ID2", "UNI_RTR", "ID2"),
            _c("RTR", "AMT2", "UNI_RTR", "AMT2"),
            _c("UNI_RTR", "ID", "TGT_RTR", "ID"),
            _c("UNI_RTR", "AMT", "TGT_RTR", "AMT"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    con = duckdb.connect()
    con.execute("CREATE SCHEMA dbt_target")
    con.execute(
        "CREATE TABLE dbt_target.stg_f__src AS "
        "SELECT * FROM (VALUES (1, 120), (2, 40), (3, 200)) t(id, amt)"
    )
    rows = sorted(con.execute(_render_dbt_sql(sql)).fetchall())
    assert rows == [(1, 170), (2, 40), (3, 250)]


def _two_source_base() -> tuple[list[NodeIR], list[ConnectorIR]]:
    nodes = [
        NodeIR(
            instance_name="SRC_A",
            transformation_name="SRC_A",
            node_type="Source Definition",
            ports=[_p("ID", "OUTPUT", "integer"), _p("VAL", "OUTPUT", "string")],
        ),
        NodeIR(
            instance_name="SQ_A",
            transformation_name="SQ_A",
            node_type="Source Qualifier",
            associated_sources=["SRC_A"],
            ports=[_p("ID", "INPUT/OUTPUT", "integer"), _p("VAL", "INPUT/OUTPUT", "string")],
        ),
        NodeIR(
            instance_name="SRC_B",
            transformation_name="SRC_B",
            node_type="Source Definition",
            ports=[_p("ID", "OUTPUT", "integer"), _p("VAL", "OUTPUT", "string")],
        ),
        NodeIR(
            instance_name="SQ_B",
            transformation_name="SQ_B",
            node_type="Source Qualifier",
            associated_sources=["SRC_B"],
            ports=[_p("ID", "INPUT/OUTPUT", "integer"), _p("VAL", "INPUT/OUTPUT", "string")],
        ),
        NodeIR(
            instance_name="TGT",
            transformation_name="TGT",
            node_type="Target Definition",
            attributes={"Truncate target table option": "YES"},
            ports=[_p("ID", "INPUT", "integer"), _p("VAL", "INPUT", "string")],
        ),
    ]
    conns = [
        _c("SRC_A", "ID", "SQ_A", "ID"),
        _c("SRC_A", "VAL", "SQ_A", "VAL"),
        _c("SRC_B", "ID", "SQ_B", "ID"),
        _c("SRC_B", "VAL", "SQ_B", "VAL"),
    ]
    return nodes, conns


def test_union_blocks_when_renamed_input_port_lacks_field_dependency() -> None:
    nodes, conns = _two_source_base()
    uni = NodeIR(
        instance_name="UNI",
        transformation_name="UNI",
        node_type="Union Transformation",
        attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
        ports=[
            _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
            _p("CUSTOM_SRC_ID", "INPUT", "integer", group_name="G1"),
            _p("CUSTOM_SRC_VAL", "INPUT", "string", group_name="G1"),
        ],
    )
    m = MappingIR(
        source_file="t.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_no_fd",
        nodes=[*nodes, uni],
        connectors=[
            *conns,
            _c("SQ_A", "ID", "UNI", "CUSTOM_SRC_ID"),
            _c("SQ_A", "VAL", "UNI", "CUSTOM_SRC_VAL"),
            _c("UNI", "ID", "TGT", "ID"),
            _c("UNI", "VAL", "TGT", "VAL"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in sql
    assert any(
        d.code == "INF-GEN-006" and "CUSTOM_SRC_ID" in d.message for d in res.diagnostics
    )


def test_union_blocks_on_conflicting_xml_field_dependency(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="A" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="B" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_conflict_fd">
        <TRANSFORMATION NAME="SQ_A" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="UNI_BAD" TYPE="Custom Transformation"
                        TEMPLATENAME="Union Transformation">
          <GROUP NAME="OUTPUT" ORDER="1" TYPE="OUTPUT"/>
          <GROUP NAME="G1" ORDER="2" TYPE="INPUT"/>
          <TRANSFORMFIELD NAME="A" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" GROUP="OUTPUT" PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="B" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" GROUP="OUTPUT" PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN1" DATATYPE="decimal" PRECISION="10"
                          SCALE="0" GROUP="G1" PORTTYPE="INPUT"/>
          <FIELDDEPENDENCY INPUTFIELD="IN1" OUTPUTFIELD="A"/>
          <FIELDDEPENDENCY INPUTFIELD="IN1" OUTPUTFIELD="B"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_A" TRANSFORMATION_NAME="SQ_A"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
        </INSTANCE>
        <INSTANCE NAME="UNI_BAD" TRANSFORMATION_NAME="UNI_BAD"
                  TRANSFORMATION_TYPE="Custom Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_A" TRANSFORMATION_NAME="TGT_A"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_A" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="ID" TOINSTANCE="UNI_BAD" TOFIELD="IN1"/>
        <CONNECTOR FROMINSTANCE="UNI_BAD" FROMFIELD="A" TOINSTANCE="TGT_A" TOFIELD="A"/>
        <CONNECTOR FROMINSTANCE="UNI_BAD" FROMFIELD="B" TOINSTANCE="TGT_A" TOFIELD="B"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "conflict_fd.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])
    m = corpus.mappings[0]
    prop = plan_corpus_hierarchies([m], corpus.workflows)[0]
    res = DeterministicConversionEngine().convert(m, prop, "duckdb", ProjectConfig())
    mart = next(f for f in res.files if f.relative_path.name == "tgt_a.sql")
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in mart.content
    assert any(
        d.code == "INF-GEN-006" and "conflicting FIELDDEPENDENCY" in d.message
        for d in res.diagnostics
    )


def test_union_blocks_when_one_input_group_mixes_unrelated_upstream_streams() -> None:
    nodes, conns = _two_source_base()
    uni = NodeIR(
        instance_name="UNI",
        transformation_name="UNI",
        node_type="Union Transformation",
        attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
        ports=[
            _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
            _p("ID1", "INPUT", "integer", group_name="G1", ref_field="ID"),
            _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
        ],
    )
    m = MappingIR(
        source_file="t.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_mixed",
        nodes=[*nodes, uni],
        connectors=[
            *conns,
            _c("SQ_A", "ID", "UNI", "ID1"),
            _c("SQ_B", "VAL", "UNI", "VAL1"),
            _c("UNI", "ID", "TGT", "ID"),
            _c("UNI", "VAL", "TGT", "VAL"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in sql
    assert any(
        d.code == "INF-GEN-006" and "multiple upstream streams" in d.message
        for d in res.diagnostics
    )


def test_ungrouped_union_blocks_when_two_streams_collapse_from_one_cte() -> None:
    src = NodeIR(
        instance_name="SRC_A",
        transformation_name="SRC_A",
        node_type="Source Definition",
        ports=[_p("A", "OUTPUT", "integer"), _p("B", "OUTPUT", "integer")],
    )
    sq = NodeIR(
        instance_name="SQ_A",
        transformation_name="SQ_A",
        node_type="Source Qualifier",
        associated_sources=["SRC_A"],
        ports=[_p("A", "INPUT/OUTPUT", "integer"), _p("B", "INPUT/OUTPUT", "integer")],
    )
    uni = NodeIR(
        instance_name="UNI",
        transformation_name="UNI",
        node_type="Union",
        ports=[_p("VAL", "INPUT/OUTPUT", "integer")],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        attributes={"Truncate target table option": "YES"},
        ports=[_p("VAL", "INPUT", "integer")],
    )
    m = MappingIR(
        source_file="t.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_collapse",
        nodes=[src, sq, uni, tgt],
        connectors=[
            _c("SRC_A", "A", "SQ_A", "A"),
            _c("SRC_A", "B", "SQ_A", "B"),
            _c("SQ_A", "A", "UNI", "VAL"),
            _c("SQ_A", "B", "UNI", "VAL"),
            _c("UNI", "VAL", "TGT", "VAL"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in sql
    assert any(
        d.code == "INF-GEN-006" and "without distinct input groups" in d.message
        for d in res.diagnostics
    )


@pytest.mark.parametrize(
    ("case_name", "uni_node", "extra_conns", "expected_fragment"),
    [
        (
            "unknown_ref_field",
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
                ports=[
                    _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
                    _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
                    _p("ID1", "INPUT", "integer", group_name="G1", ref_field="NO_SUCH"),
                    _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
                ],
            ),
            [_c("SQ_A", "ID", "UNI", "ID1"), _c("SQ_A", "VAL", "UNI", "VAL1")],
            "unknown output port 'NO_SUCH'",
        ),
        (
            "duplicate_group_target",
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
                ports=[
                    _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
                    _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
                    _p("ID1", "INPUT", "integer", group_name="G1", ref_field="ID"),
                    _p("ID1_DUP", "INPUT", "integer", group_name="G1", ref_field="ID"),
                    _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
                ],
            ),
            [_c("SQ_A", "ID", "UNI", "ID1"), _c("SQ_A", "VAL", "UNI", "VAL1")],
            "maps multiple input ports",
        ),
        (
            "duplicate_connector_on_input_port",
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
                ports=[
                    _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
                    _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
                    _p("ID1", "INPUT", "integer", group_name="G1", ref_field="ID"),
                    _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
                ],
            ),
            [
                _c("SQ_A", "ID", "UNI", "ID1"),
                _c("SQ_B", "ID", "UNI", "ID1"),
                _c("SQ_A", "VAL", "UNI", "VAL1"),
            ],
            "receives multiple incoming connectors",
        ),
        (
            "missing_group_on_input_port",
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={"group_type:OUTPUT": "OUTPUT"},
                ports=[
                    _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
                    _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
                    _p("ID1", "INPUT", "integer", ref_field="ID"),
                    _p("VAL1", "INPUT", "string", ref_field="VAL"),
                ],
            ),
            [_c("SQ_A", "ID", "UNI", "ID1"), _c("SQ_A", "VAL", "UNI", "VAL1")],
            "has no GROUP assignment",
        ),
        (
            "type_mismatch_across_branches",
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={
                    "group_type:OUTPUT": "OUTPUT",
                    "group_type:G1": "INPUT",
                    "group_type:G2": "INPUT",
                },
                ports=[
                    _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
                    _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
                    _p("ID1", "INPUT", "integer", group_name="G1", ref_field="ID"),
                    _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
                    _p("ID2", "INPUT", "integer", group_name="G2", ref_field="ID"),
                    _p("VAL2", "INPUT", "string", group_name="G2", ref_field="VAL"),
                ],
            ),
            [
                _c("SQ_A", "ID", "UNI", "ID1"),
                _c("SQ_A", "VAL", "UNI", "VAL1"),
                _c("SQ_B", "VAL", "UNI", "ID2"),
                _c("SQ_B", "VAL", "UNI", "VAL2"),
            ],
            "numeric",
        ),
    ],
)
def test_union_fail_closed_edge_cases(
    case_name: str,
    uni_node: NodeIR,
    extra_conns: list[ConnectorIR],
    expected_fragment: str,
) -> None:
    nodes, conns = _two_source_base()
    m = MappingIR(
        source_file=f"{case_name}.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name=f"m_{case_name}",
        nodes=[*nodes, uni_node],
        connectors=[
            *conns,
            *extra_conns,
            _c("UNI", "ID", "TGT", "ID"),
            _c("UNI", "VAL", "TGT", "VAL"),
        ],
    )
    res, sql = _convert(m)
    assert res.status == "PARTIAL", f"{case_name}: expected PARTIAL, got {res.status}"
    assert "TODO(inf2dbt)" in sql, f"{case_name}: expected TODO marker in SQL"
    assert any(
        d.code == "INF-GEN-006" and expected_fragment in d.message for d in res.diagnostics
    ), f"{case_name}: expected {expected_fragment!r} in {[d.message for d in res.diagnostics]}"


def test_union_with_no_connected_groups_blocks_and_emits_valid_oracle_sql() -> None:
    nodes, conns = _two_source_base()
    uni = NodeIR(
        instance_name="UNI_EMPTY",
        transformation_name="UNI_EMPTY",
        node_type="Union Transformation",
        attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
        ports=[
            _p("ID", "OUTPUT", "integer", group_name="OUTPUT"),
            _p("VAL", "OUTPUT", "string", group_name="OUTPUT"),
            _p("ID1", "INPUT", "integer", group_name="G1", ref_field="ID"),
            _p("VAL1", "INPUT", "string", group_name="G1", ref_field="VAL"),
        ],
    )
    m = MappingIR(
        source_file="empty.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_empty",
        nodes=[*nodes, uni],
        connectors=[
            *conns,
            _c("UNI_EMPTY", "ID", "TGT", "ID"),
            _c("UNI_EMPTY", "VAL", "TGT", "VAL"),
        ],
    )
    res, sql = _convert(m, dialect="oracle")
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in sql
    assert "from dual" in sql.lower()
    assert any(
        d.code == "INF-GEN-006" and "no connected input groups" in d.message
        for d in res.diagnostics
    )
