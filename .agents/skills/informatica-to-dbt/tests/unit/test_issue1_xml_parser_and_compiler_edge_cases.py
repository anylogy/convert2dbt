from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import jinja2
import pytest
import sqlglot
import yaml
from signing_helpers import cli_approve

from inf2dbt.analyze.complexity import assess_mapping
from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import legacy_task_commands
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import has_todo_marker, strip_jinja_for_sqlglot
from inf2dbt.convert.legacy_tests import _is_nullable_joiner_port
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult, ErrorSeverity
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy


def _convert_mart(
    mapping: MappingIR,
    *,
    dialect: str = "duckdb",
) -> tuple[ConversionResult, str]:
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_issue1")
    res = DeterministicConversionEngine().convert(
        mapping, prop, dialect, ProjectConfig(target_dialect=dialect)
    )
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[:2] == ("models", "marts") and f.relative_path.suffix == ".sql"
    )
    return res, mart.content


def _render_sql(sql: str, *, table_map: dict[str, str] | None = None) -> str:
    mapping = table_map or {}
    return jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(sql).render(
        config=lambda **_k: "",
        ref=lambda name: mapping.get(name, name.split("__", 1)[-1]),
        source=lambda _s, t: mapping.get(t, t),
        var=lambda _k, d=None: d,
        is_incremental=lambda: False,
    )


def _ingest_xml(tmp_path: Path, name: str, xml_text: str):
    xml_path = tmp_path / name
    xml_path.write_text(xml_text, encoding="utf-8")
    return normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])


# ---------------------------------------------------------------------------
# 1. Joiner Master port metadata fallbacks and fail-closed self-join guard
# ---------------------------------------------------------------------------


def _joiner_xml(
    master_port_snippet: str,
    *,
    join_type: str = "Detail Outer Join",
    detail_port_snippet: str = (
        '<TRANSFORMFIELD NAME="D_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0" '
        'PORTTYPE="INPUT/OUTPUT"/>\n'
        '<TRANSFORMFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2" '
        'PORTTYPE="INPUT/OUTPUT"/>'
    ),
) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="SALES" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_CUSTOMERS" DATABASETYPE="Oracle" DBDNAME="ORA_SALES">
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="CUST_NAME" DATATYPE="varchar2" PRECISION="40" SCALE="0"/>
      </SOURCE>
      <SOURCE NAME="SRC_ORDERS" DATABASETYPE="Oracle" DBDNAME="ORA_SALES">
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="ORDER_AMT" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TGT_CUST_ORDERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="CUST_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="CUST_NAME" DATATYPE="varchar2" PRECISION="40" SCALE="0"/>
        <TARGETFIELD NAME="ORDER_AMT" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </TARGET>
      <MAPPING NAME="m_join_cust_orders">
        <TRANSFORMATION NAME="SQ_CUSTOMERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="JNR_CUST_ORD" TYPE="Joiner">
          {master_port_snippet}
          {detail_port_snippet}
          <TABLEATTRIBUTE NAME="Join Type" VALUE="{join_type}"/>
          <TABLEATTRIBUTE NAME="Join Condition" VALUE="M_CUST_ID = D_CUST_ID"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_CUSTOMERS" TRANSFORMATION_NAME="SRC_CUSTOMERS"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SRC_ORDERS" TRANSFORMATION_NAME="SRC_ORDERS"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_CUSTOMERS" TRANSFORMATION_NAME="SQ_CUSTOMERS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_CUSTOMERS"/>
        </INSTANCE>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ORDERS"/>
        </INSTANCE>
        <INSTANCE NAME="JNR_CUST_ORD" TRANSFORMATION_NAME="JNR_CUST_ORD"
                  TRANSFORMATION_TYPE="Joiner" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_CUST_ORDERS" TRANSFORMATION_NAME="TGT_CUST_ORDERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_ID"
                   TOINSTANCE="SQ_CUSTOMERS" TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_NAME"
                   TOINSTANCE="SQ_CUSTOMERS" TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="CUST_ID"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_AMT"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="ORDER_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="CUST_ID"
                   TOINSTANCE="JNR_CUST_ORD" TOFIELD="M_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="CUST_NAME"
                   TOINSTANCE="JNR_CUST_ORD" TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="CUST_ID"
                   TOINSTANCE="JNR_CUST_ORD" TOFIELD="D_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_AMT"
                   TOINSTANCE="JNR_CUST_ORD" TOFIELD="ORDER_AMT"/>
        <CONNECTOR FROMINSTANCE="JNR_CUST_ORD" FROMFIELD="M_CUST_ID"
                   TOINSTANCE="TGT_CUST_ORDERS" TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="JNR_CUST_ORD" FROMFIELD="CUST_NAME"
                   TOINSTANCE="TGT_CUST_ORDERS" TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="JNR_CUST_ORD" FROMFIELD="ORDER_AMT"
                   TOINSTANCE="TGT_CUST_ORDERS" TOFIELD="ORDER_AMT"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


@pytest.mark.parametrize(
    ("case_id", "master_snippet"),
    [
        (
            "transformfieldattr",
            """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <TRANSFORMFIELDATTR NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <TRANSFORMFIELDATTR NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
            """,
        ),
        (
            "fieldattribute",
            """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <FIELDATTRIBUTE NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <FIELDATTRIBUTE NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
            """,
        ),
        (
            "inputgroupname",
            """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" INPUTGROUPNAME="Master"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" INPUTGROUPNAME="Master"/>
            """,
        ),
    ],
)
def test_joiner_master_metadata_fallbacks_join_distinct_streams_and_execute_duckdb(
    tmp_path: Path,
    case_id: str,
    master_snippet: str,
) -> None:
    corpus = _ingest_xml(tmp_path, f"jnr_{case_id}.xml", _joiner_xml(master_snippet))
    mapping = corpus.mappings[0]
    jnr = next(n for n in mapping.nodes if n.instance_name == "JNR_CUST_ORD")
    ports = {p.name: p for p in jnr.ports}
    assert ports["M_CUST_ID"].master_port is True
    assert ports["CUST_NAME"].master_port is True
    assert ports["D_CUST_ID"].master_port is False
    assert ports["ORDER_AMT"].master_port is False
    if case_id in ("transformfieldattr", "fieldattribute"):
        assert ports["M_CUST_ID"].field_attributes["Master"] == "YES"
    else:
        assert ports["M_CUST_ID"].group_name == "Master"

    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    lower_sql = sql.lower()
    assert "from sq_customers m\n    left join sq_orders d" in lower_sql
    assert "m.cust_id = d.cust_id" in lower_sql

    con = duckdb.connect()
    try:
        con.execute(
            "create table src_customers as select * from "
            "(values (1, 'Alice'), (2, 'Bob')) t(cust_id, cust_name)"
        )
        con.execute(
            "create table src_orders as select * from "
            "(values (1, 150.00), (3, 99.00)) t(cust_id, order_amt)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [(1, "Alice", 150), (2, "Bob", None)]
    finally:
        con.close()


def test_joiner_without_master_markers_fails_closed_with_inf_gen_006(tmp_path: Path) -> None:
    unmarked_master = """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
    """
    corpus = _ingest_xml(tmp_path, "jnr_unmarked.xml", _joiner_xml(unmarked_master))
    mapping = corpus.mappings[0]

    for dialect in ("duckdb", "oracle"):
        res, sql = _convert_mart(mapping, dialect=dialect)
        assert res.status == "PARTIAL"
        assert has_todo_marker(sql)
        assert "left join" not in sql.lower()
        assert "inner join" not in sql.lower()
        assert any(
            d.code == "INF-GEN-006"
            and d.severity == ErrorSeverity.ERROR
            and d.node_name == "JNR_CUST_ORD"
            and "Master" in d.message
            for d in res.diagnostics
        ), [d.message for d in res.diagnostics]
        parsed = sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read=dialect)
        assert list(parsed.find_all(sqlglot.exp.Join)) == []


def test_joiner_with_all_ports_marked_master_fails_closed_with_inf_gen_006(
    tmp_path: Path,
) -> None:
    all_master_m = """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT/MASTER"/>
    """
    all_master_d = """
          <TRANSFORMFIELD NAME="D_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT/MASTER"/>
    """
    corpus = _ingest_xml(
        tmp_path,
        "jnr_all_master.xml",
        _joiner_xml(all_master_m, detail_port_snippet=all_master_d),
    )
    res, sql = _convert_mart(corpus.mappings[0], dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    parsed = sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read="duckdb")
    assert list(parsed.find_all(sqlglot.exp.Join)) == []
    assert any(
        d.code == "INF-GEN-006" and "no connected Detail stream" in d.message
        for d in res.diagnostics
    ), [d.message for d in res.diagnostics]


def test_joiner_master_outer_polarity_and_legacy_nullability_use_fieldattr_master(
    tmp_path: Path,
) -> None:
    master_attr_snippet = """
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <TRANSFORMFIELDATTR NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT">
            <TRANSFORMFIELDATTR NAME="Master" VALUE="YES"/>
          </TRANSFORMFIELD>
    """
    corpus = _ingest_xml(
        tmp_path,
        "jnr_master_outer.xml",
        _joiner_xml(master_attr_snippet, join_type="Master Outer Join"),
    )
    mapping = corpus.mappings[0]
    jnr = next(n for n in mapping.nodes if n.instance_name == "JNR_CUST_ORD")
    ports = {p.name: p for p in jnr.ports}
    assert _is_nullable_joiner_port(jnr, ports["M_CUST_ID"]) is True
    assert _is_nullable_joiner_port(jnr, ports["D_CUST_ID"]) is False

    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "from sq_orders d\n    left join sq_customers m" in sql.lower()


# ---------------------------------------------------------------------------
# 2. Lookup positional condition resolution on same-named lookup & input ports
# ---------------------------------------------------------------------------


def _same_name_lookup_mapping(
    cond: str,
    *,
    cached: str = "YES",
    policy: str = "Use First Value",
    combined_input_lookup_port: bool = False,
) -> MappingIR:
    src = NodeIR(
        instance_name="SRC_ORD",
        transformation_name="SRC_ORD",
        node_type="Source Definition",
        ports=[
            PortIR(name="CUSTOMER_ID", datatype="integer", precision=10, port_type="OUTPUT"),
            PortIR(name="EFF_DATE", datatype="date/time", port_type="OUTPUT"),
        ],
    )
    sq = NodeIR(
        instance_name="SQ_ORD",
        transformation_name="SQ_ORD",
        node_type="Source Qualifier",
        associated_sources=["SRC_ORD"],
        ports=[
            PortIR(name="CUSTOMER_ID", datatype="integer", precision=10, port_type="INPUT/OUTPUT"),
            PortIR(name="EFF_DATE", datatype="date/time", port_type="INPUT/OUTPUT"),
        ],
    )
    if combined_input_lookup_port:
        lkp_ports = [
            PortIR(
                name="CUSTOMER_ID",
                datatype="integer",
                precision=10,
                port_type="LOOKUP",
                raw_port_type="INPUT/OUTPUT/LOOKUP",
            ),
            PortIR(
                name="EFF_DATE",
                datatype="date/time",
                port_type="LOOKUP",
                raw_port_type="INPUT/LOOKUP",
            ),
            PortIR(
                name="END_DATE",
                datatype="date/time",
                port_type="LOOKUP",
                raw_port_type="LOOKUP",
            ),
            PortIR(
                name="TIER",
                datatype="string",
                precision=20,
                port_type="LOOKUP",
                raw_port_type="LOOKUP/OUTPUT",
                default_value="'UNKNOWN'",
            ),
        ]
    else:
        lkp_ports = [
            PortIR(name="CUSTOMER_ID", datatype="integer", precision=10, port_type="INPUT"),
            PortIR(name="EFF_DATE", datatype="date/time", port_type="INPUT"),
            PortIR(
                name="CUSTOMER_ID",
                datatype="integer",
                precision=10,
                port_type="LOOKUP",
                raw_port_type="LOOKUP/OUTPUT",
            ),
            PortIR(
                name="EFF_DATE",
                datatype="date/time",
                port_type="LOOKUP",
                raw_port_type="LOOKUP",
            ),
            PortIR(
                name="END_DATE",
                datatype="date/time",
                port_type="LOOKUP",
                raw_port_type="LOOKUP",
            ),
            PortIR(
                name="TIER",
                datatype="string",
                precision=20,
                port_type="LOOKUP",
                raw_port_type="LOOKUP/OUTPUT",
                default_value="'UNKNOWN'",
            ),
        ]
    lkp = NodeIR(
        instance_name="LKP_TIER",
        transformation_name="LKP_TIER",
        node_type="Lookup Procedure",
        attributes={
            "Lookup table name": "DIM_TIER",
            "Lookup condition": cond,
            "Lookup policy on multiple match": policy,
            "Lookup caching enabled": cached,
        },
        ports=lkp_ports,
    )
    tgt = NodeIR(
        instance_name="TGT_ORD",
        transformation_name="TGT_ORD",
        node_type="Target Definition",
        ports=[
            PortIR(name="CUSTOMER_ID", datatype="integer", precision=10, port_type="INPUT"),
            PortIR(name="TIER", datatype="string", precision=20, port_type="INPUT"),
        ],
    )
    return MappingIR(
        source_file="same_name_lkp.xml",
        source_sha256="1" * 64,
        folder_name="SALES",
        mapping_name="m_lkp_same_name",
        source_db_types=["Oracle"],
        nodes=[src, sq, lkp, tgt],
        connectors=[
            ConnectorIR(
                from_instance="SRC_ORD",
                from_field="CUSTOMER_ID",
                to_instance="SQ_ORD",
                to_field="CUSTOMER_ID",
            ),
            ConnectorIR(
                from_instance="SRC_ORD",
                from_field="EFF_DATE",
                to_instance="SQ_ORD",
                to_field="EFF_DATE",
            ),
            ConnectorIR(
                from_instance="SQ_ORD",
                from_field="CUSTOMER_ID",
                to_instance="LKP_TIER",
                to_field="CUSTOMER_ID",
            ),
            ConnectorIR(
                from_instance="SQ_ORD",
                from_field="EFF_DATE",
                to_instance="LKP_TIER",
                to_field="EFF_DATE",
            ),
            ConnectorIR(
                from_instance="SQ_ORD",
                from_field="CUSTOMER_ID",
                to_instance="TGT_ORD",
                to_field="CUSTOMER_ID",
            ),
            ConnectorIR(
                from_instance="LKP_TIER",
                from_field="TIER",
                to_instance="TGT_ORD",
                to_field="TIER",
            ),
        ],
    )


def _run_same_name_lkp_duckdb(sql: str) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    try:
        con.execute(
            "create table src_ord as select * from (values "
            "(10, date '2024-06-15'), "
            "(20, date '2024-06-15'), "
            "(30, date '2024-06-15'), "
            "(null, date '2024-06-15')) t(customer_id, eff_date)"
        )
        con.execute(
            "create table dim_tier as select * from (values "
            "(10, date '2024-01-01', date '2024-12-31', 'GOLD'), "
            "(20, date '2023-01-01', date '2023-12-31', 'EXPIRED'), "
            "(null, date '2024-01-01', date '2024-12-31', 'NULL_MATCH')) "
            "t(customer_id, eff_date, end_date, tier)"
        )
        rows = con.execute(_render_sql(sql)).fetchall()
        return sorted(rows, key=lambda r: (r[0] is None, r[0] or 0, r[1]))
    finally:
        con.close()


@pytest.mark.parametrize("combined_port", [False, True])
def test_lookup_same_named_equality_and_range_conditions_qualify_positionally(
    combined_port: bool,
) -> None:
    m_eq = _same_name_lookup_mapping(
        "CUSTOMER_ID = CUSTOMER_ID",
        cached="YES",
        combined_input_lookup_port=combined_port,
    )
    res_eq, sql_eq = _convert_mart(m_eq, dialect="duckdb")
    assert res_eq.status == "CONVERTED", [d.message for d in res_eq.diagnostics]
    assert "lkp.customer_id is not distinct from u.customer_id" in sql_eq.lower()
    assert "u.customer_id is not distinct from u.customer_id" not in sql_eq.lower()
    assert _run_same_name_lkp_duckdb(sql_eq) == [
        (10, "GOLD"),
        (20, "EXPIRED"),
        (30, "UNKNOWN"),
        (None, "NULL_MATCH"),
    ]

    m_uncached = _same_name_lookup_mapping(
        "CUSTOMER_ID = CUSTOMER_ID",
        cached="NO",
        combined_input_lookup_port=combined_port,
    )
    res_u, sql_u = _convert_mart(m_uncached, dialect="duckdb")
    assert res_u.status == "CONVERTED", [d.message for d in res_u.diagnostics]
    assert "lkp.customer_id = u.customer_id" in sql_u.lower()
    assert "u.customer_id = u.customer_id" not in sql_u.lower()
    assert _run_same_name_lkp_duckdb(sql_u) == [
        (10, "GOLD"),
        (20, "EXPIRED"),
        (30, "UNKNOWN"),
        (None, "UNKNOWN"),
    ]

    m_range = _same_name_lookup_mapping(
        "CUSTOMER_ID = CUSTOMER_ID AND EFF_DATE <= EFF_DATE AND END_DATE >= EFF_DATE",
        cached="YES",
        combined_input_lookup_port=combined_port,
    )
    res_r, sql_r = _convert_mart(m_range, dialect="duckdb")
    assert res_r.status == "CONVERTED", [d.message for d in res_r.diagnostics]
    assert "lkp.eff_date <= u.eff_date" in sql_r.lower()
    assert "lkp.end_date >= u.eff_date" in sql_r.lower()
    assert _run_same_name_lkp_duckdb(sql_r) == [
        (10, "GOLD"),
        (20, "UNKNOWN"),
        (30, "UNKNOWN"),
        (None, "NULL_MATCH"),
    ]

    res_ora, sql_ora = _convert_mart(m_range, dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql_ora), read="oracle")
    assert "lkp.customer_id = u.customer_id" in sql_ora.lower()
    assert "lkp.eff_date <= u.eff_date" in sql_ora.lower()


def test_lookup_same_named_ports_catch_type_mismatch_instead_of_self_compare() -> None:
    m = _same_name_lookup_mapping("CUSTOMER_ID = CUSTOMER_ID", cached="YES")
    lkp = next(n for n in m.nodes if n.instance_name == "LKP_TIER")
    mismatched_ports = [
        p.model_copy(update={"datatype": "string"})
        if p.name == "CUSTOMER_ID" and p.port_type == "LOOKUP"
        else p
        for p in lkp.ports
    ]
    m_bad = m.model_copy(
        update={
            "nodes": [
                n.model_copy(update={"ports": mismatched_ports})
                if n.instance_name == "LKP_TIER"
                else n
                for n in m.nodes
            ]
        }
    )
    res, sql = _convert_mart(m_bad, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(
        d.code == "INF-GEN-006" and "Lookup LKP_TIER" in d.message for d in res.diagnostics
    ), [d.message for d in res.diagnostics]


# ---------------------------------------------------------------------------
# 3. Folder-level reusable <TASK> definitions (Command, Email, Decision, Timer)
# ---------------------------------------------------------------------------


def _workflow_with_reusable_tasks_xml() -> str:
    return """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="FINANCE" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_GL" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="GL_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_GL" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="GL_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_gl_load">
        <TRANSFORMATION NAME="SQ_GL" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="GL_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_GL" TRANSFORMATION_NAME="SRC_GL"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_GL" TRANSFORMATION_NAME="SQ_GL"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_GL"/>
        </INSTANCE>
        <INSTANCE NAME="TGT_GL" TRANSFORMATION_NAME="TGT_GL"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_GL" FROMFIELD="GL_ID" TOINSTANCE="SQ_GL" TOFIELD="GL_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_GL" FROMFIELD="GL_ID" TOINSTANCE="TGT_GL" TOFIELD="GL_ID"/>
      </MAPPING>
      <TASK NAME="cmd_reusable_archive" REUSABLE="YES" TYPE="Command" VERSIONNUMBER="1">
        <ATTRIBUTE NAME="Fail task if any command fails" VALUE="YES"/>
        <VALUEPAIR EXECORDER="2" NAME="cleanup" REVERSEASSIGNMENT="NO"
                   VALUE="/opt/fin/cleanup.sh --token secretTok99"/>
        <VALUEPAIR EXECORDER="1" NAME="archive" REVERSEASSIGNMENT="NO"
                   VALUE="/opt/fin/archive.sh /data/gl"/>
      </TASK>
      <TASK NAME="eml_reusable_ops" REUSABLE="YES" TYPE="Email" VERSIONNUMBER="1">
        <ATTRIBUTE NAME="Email User Name" VALUE="fin-ops@example.com"/>
        <ATTRIBUTE NAME="Email Subject" VALUE="GL Load Completed"/>
      </TASK>
      <TASK NAME="dec_reusable_gate" REUSABLE="YES" TYPE="Decision" VERSIONNUMBER="1">
        <ATTRIBUTE NAME="Decision Name" VALUE="$s_m_gl_load.Status = SUCCEEDED"/>
      </TASK>
      <TASK NAME="tmr_reusable_wait" REUSABLE="YES" TYPE="Timer" VERSIONNUMBER="1">
        <ATTRIBUTE NAME="Start Options" VALUE="Relative"/>
        <TIMER>
          <STARTOPTIONS STARTTYPE="START_RELATIVE_TO_PREVIOUSTASK"/>
          <TIMERTYPE RELATIVE="YES" DAYS="0" HOURS="0" MINUTES="15"/>
        </TIMER>
      </TASK>
      <WORKFLOW NAME="wf_gl_daily" REUSABLE="NO">
        <SESSION NAME="s_m_gl_load" MAPPINGNAME="m_gl_load" REUSABLE="NO">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASK NAME="Start" REUSABLE="NO" TYPE="Start" VERSIONNUMBER="1"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start" REUSABLE="NO"
                      ISENABLED="YES"/>
        <TASKINSTANCE NAME="s_m_gl_load" TASKNAME="s_m_gl_load" TASKTYPE="Session"
                      REUSABLE="NO" FAIL_PARENT_IF_INSTANCE_FAILS="YES" ISENABLED="YES"/>
        <TASKINSTANCE NAME="cmd_archive_step" TASKNAME="cmd_reusable_archive" TASKTYPE="Command"
                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES" ISENABLED="YES"/>
        <TASKINSTANCE NAME="eml_notify_step" TASKNAME="eml_reusable_ops" TASKTYPE="Email"
                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="NO" ISENABLED="YES">
          <ATTRIBUTE NAME="Email Subject" VALUE="GL Daily Override Subject"/>
        </TASKINSTANCE>
        <TASKINSTANCE NAME="dec_gate_step" TASKNAME="dec_reusable_gate" TASKTYPE="Decision"
                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES" ISENABLED="YES"/>
        <TASKINSTANCE NAME="tmr_wait_step" TASKNAME="tmr_reusable_wait" TASKTYPE="Timer"
                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES" ISENABLED="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_gl_load" CONDITION=""/>
        <WORKFLOWLINK FROMTASK="s_m_gl_load" TOTASK="cmd_archive_step"
                      CONDITION="$s_m_gl_load.Status = SUCCEEDED"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def test_folder_level_reusable_tasks_preserve_commands_and_attributes_and_feed_proposal(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    corpus = _ingest_xml(tmp_path, "reusable_tasks.xml", _workflow_with_reusable_tasks_xml())
    wf = corpus.workflows[0]
    tasks = {t.instance_name: t for t in wf.tasks}

    cmd = tasks["cmd_archive_step"]
    assert cmd.reusable is True
    assert cmd.task_name == "cmd_reusable_archive"
    assert cmd.attributes["Fail task if any command fails"] == "YES"
    assert legacy_task_commands(cmd) == [
        ("archive", "/opt/fin/archive.sh /data/gl"),
        ("cleanup", "/opt/fin/cleanup.sh --token secretTok99"),
    ]

    eml = tasks["eml_notify_step"]
    assert eml.attributes["Email User Name"] == "fin-ops@example.com"
    assert eml.attributes["Email Subject"] == "GL Daily Override Subject"

    dec = tasks["dec_gate_step"]
    assert dec.attributes["Decision Name"] == "$s_m_gl_load.Status = SUCCEEDED"

    tmr = tasks["tmr_wait_step"]
    assert tmr.attributes["Start Options"] == "Relative"
    assert tmr.attributes["timer_timertype_minutes"] == "15"

    # End-to-end CLI check: folder-level reusable Command task flows into proposal review (#86)
    cmd_only_xml = tmp_path / "wf_cmd_only.xml"
    cmd_only_xml.write_text(
        _workflow_with_reusable_tasks_xml()
        .replace(
            '<TASKINSTANCE NAME="dec_gate_step" TASKNAME="dec_reusable_gate" TASKTYPE="Decision"\n'
            '                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES"'
            ' ISENABLED="YES"/>',
            "",
        )
        .replace(
            '<TASKINSTANCE NAME="tmr_wait_step" TASKNAME="tmr_reusable_wait" TASKTYPE="Timer"\n'
            '                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES"'
            ' ISENABLED="YES"/>',
            "",
        ),
        encoding="utf-8",
    )
    work = tmp_path / "cli_run"
    assert main(
        [
            "ingest",
            "--input",
            str(cmd_only_xml),
            "--out-ir",
            str(work / "ir"),
            "--state-db",
            str(work / "state.db"),
        ]
    ) == 0
    capsys.readouterr()

    assert main(
        [
            "propose",
            "--ir-dir",
            str(work / "ir"),
            "--out-proposal",
            str(work / "proposals"),
            "--state-db",
            str(work / "state.db"),
            "--format",
            "md",
            "--force",
        ]
    ) == 0
    md = capsys.readouterr().out
    assert "cmd_archive_step" in md
    assert "secretTok99" not in md

    prop_doc = yaml.safe_load(
        next((work / "proposals").glob("*.yml")).read_text(encoding="utf-8")
    )
    [cmd_spec] = prop_doc["command_tasks"]
    assert cmd_spec["instance_name"] == "cmd_archive_step"
    assert [c["name"] for c in cmd_spec["legacy_commands"]] == ["archive", "cleanup"]

    assert cli_approve(
        main,
        ["approve", "--proposal", str(work / "proposals"), "--state-db", str(work / "state.db")],
    ) == 0
    capsys.readouterr()

    rc = main(
        [
            "convert",
            "--proposal",
            str(work / "proposals"),
            "--ir-dir",
            str(work / "ir"),
            "--dbt-dir",
            str(work / "dbt"),
            "--target-dialect",
            "duckdb",
            "--packages-mode",
            "local",
            "--state-db",
            str(work / "state.db"),
            "--format",
            "json",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert any(d["code"] == "INF-DAG-007" for d in payload["diagnostics"])


def test_folder_level_reusable_task_resolves_across_split_xml_files(tmp_path: Path) -> None:
    tasks_xml = tmp_path / "tasks.xml"
    tasks_xml.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FINANCE" SHARED="NOTSHARED">
      <TASK NAME="cmd_cross_file" REUSABLE="YES" TYPE="Command">
        <VALUEPAIR EXECORDER="1" NAME="run_job" VALUE="/opt/scripts/run.sh"/>
      </TASK>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
""",
        encoding="utf-8",
    )
    wf_xml = tmp_path / "wf.xml"
    wf_xml.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FINANCE" SHARED="NOTSHARED">
      <WORKFLOW NAME="wf_cross_file">
        <TASK NAME="Start" REUSABLE="NO" TYPE="Start"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start" REUSABLE="NO"/>
        <TASKINSTANCE NAME="cmd_step" TASKNAME="cmd_cross_file" TASKTYPE="Command"
                      REUSABLE="YES" FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
""",
        encoding="utf-8",
    )
    b1 = split_powermart_xml(load_powermart_xml(tasks_xml))
    b2 = split_powermart_xml(load_powermart_xml(wf_xml))
    corpus = normalize_bundles([b1, b2])
    wf = corpus.workflows[0]
    cmd = next(t for t in wf.tasks if t.instance_name == "cmd_step")
    assert legacy_task_commands(cmd) == [("run_job", "/opt/scripts/run.sh")]


def test_workflow_local_vs_folder_reusable_task_precedence(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FINANCE" SHARED="NOTSHARED">
      <TASK NAME="cmd_shared_name" REUSABLE="YES" TYPE="Command">
        <VALUEPAIR EXECORDER="1" NAME="folder_cmd" VALUE="/opt/folder.sh"/>
      </TASK>
      <WORKFLOW NAME="wf_prec">
        <TASK NAME="Start" REUSABLE="NO" TYPE="Start"/>
        <TASK NAME="cmd_shared_name" REUSABLE="NO" TYPE="Command">
          <VALUEPAIR EXECORDER="1" NAME="local_cmd" VALUE="/opt/local.sh"/>
        </TASK>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start" REUSABLE="NO"/>
        <TASKINSTANCE NAME="cmd_use_reusable" TASKNAME="cmd_shared_name" TASKTYPE="Command"
                      REUSABLE="YES"/>
        <TASKINSTANCE NAME="cmd_use_local" TASKNAME="cmd_shared_name" TASKTYPE="Command"
                      REUSABLE="NO"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    corpus = _ingest_xml(tmp_path, "task_prec.xml", xml)
    tasks = {t.instance_name: t for t in corpus.workflows[0].tasks}
    assert legacy_task_commands(tasks["cmd_use_reusable"]) == [("folder_cmd", "/opt/folder.sh")]
    assert legacy_task_commands(tasks["cmd_use_local"]) == [("local_cmd", "/opt/local.sh")]


# ---------------------------------------------------------------------------
# 4. Union with same-named INPUT and OUTPUT ports
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("output_after_input", [True, False])
def test_union_same_named_input_and_output_ports_preserves_all_branches(
    tmp_path: Path,
    output_after_input: bool,
) -> None:
    input_fields_xml = """
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          INPUTGROUPNAME="GRP_ONLINE" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="AMOUNT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          INPUTGROUPNAME="GRP_ONLINE" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="ORDER_ID1" DATATYPE="integer" PRECISION="10" SCALE="0"
                          GROUP="GRP_STORE" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="AMOUNT1" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          GROUP="GRP_STORE" PORTTYPE="INPUT"/>
    """
    output_fields_xml = """
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          GROUP="OUTPUT" PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="AMOUNT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          GROUP="OUTPUT" PORTTYPE="OUTPUT"/>
    """
    fields_block = (
        f"{input_fields_xml}\n{output_fields_xml}"
        if output_after_input
        else f"{output_fields_xml}\n{input_fields_xml}"
    )
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="SALES" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_ONLINE" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMOUNT" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_STORE" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMOUNT" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TGT_ALL_ORDERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="AMOUNT" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </TARGET>
      <MAPPING NAME="m_union_orders">
        <TRANSFORMATION NAME="SQ_ONLINE" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMOUNT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="SQ_STORE" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMOUNT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="UNI_ORDERS" TYPE="Custom Transformation"
                        TEMPLATENAME="Union Transformation">
          <GROUP NAME="OUTPUT" ORDER="1" TYPE="OUTPUT"/>
          <GROUP NAME="GRP_ONLINE" ORDER="2" TYPE="INPUT"/>
          <GROUP NAME="GRP_STORE" ORDER="3" TYPE="INPUT"/>
          {fields_block}
          <FIELDDEPENDENCY INPUTFIELD="ORDER_ID" OUTPUTFIELD="ORDER_ID"/>
          <FIELDDEPENDENCY INPUTFIELD="AMOUNT" OUTPUTFIELD="AMOUNT"/>
          <FIELDDEPENDENCY INPUTFIELD="ORDER_ID1" OUTPUTFIELD="ORDER_ID"/>
          <FIELDDEPENDENCY INPUTFIELD="AMOUNT1" OUTPUTFIELD="AMOUNT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ONLINE" TRANSFORMATION_NAME="SRC_ONLINE"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SRC_STORE" TRANSFORMATION_NAME="SRC_STORE"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ONLINE" TRANSFORMATION_NAME="SQ_ONLINE"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ONLINE"/>
        </INSTANCE>
        <INSTANCE NAME="SQ_STORE" TRANSFORMATION_NAME="SQ_STORE"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_STORE"/>
        </INSTANCE>
        <INSTANCE NAME="UNI_ORDERS" TRANSFORMATION_NAME="UNI_ORDERS"
                  TRANSFORMATION_TYPE="Custom Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_ALL_ORDERS" TRANSFORMATION_NAME="TGT_ALL_ORDERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_ONLINE" FROMFIELD="ORDER_ID"
                   TOINSTANCE="SQ_ONLINE" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ONLINE" FROMFIELD="AMOUNT"
                   TOINSTANCE="SQ_ONLINE" TOFIELD="AMOUNT"/>
        <CONNECTOR FROMINSTANCE="SRC_STORE" FROMFIELD="ORDER_ID"
                   TOINSTANCE="SQ_STORE" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_STORE" FROMFIELD="AMOUNT"
                   TOINSTANCE="SQ_STORE" TOFIELD="AMOUNT"/>
        <CONNECTOR FROMINSTANCE="SQ_ONLINE" FROMFIELD="ORDER_ID"
                   TOINSTANCE="UNI_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ONLINE" FROMFIELD="AMOUNT"
                   TOINSTANCE="UNI_ORDERS" TOFIELD="AMOUNT"/>
        <CONNECTOR FROMINSTANCE="SQ_STORE" FROMFIELD="ORDER_ID"
                   TOINSTANCE="UNI_ORDERS" TOFIELD="ORDER_ID1"/>
        <CONNECTOR FROMINSTANCE="SQ_STORE" FROMFIELD="AMOUNT"
                   TOINSTANCE="UNI_ORDERS" TOFIELD="AMOUNT1"/>
        <CONNECTOR FROMINSTANCE="UNI_ORDERS" FROMFIELD="ORDER_ID"
                   TOINSTANCE="TGT_ALL_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="UNI_ORDERS" FROMFIELD="AMOUNT"
                   TOINSTANCE="TGT_ALL_ORDERS" TOFIELD="AMOUNT"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    corpus = _ingest_xml(tmp_path, f"uni_shadow_{output_after_input}.xml", xml)
    res, sql = _convert_mart(corpus.mappings[0], dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "union all" in sql.lower()
    assert "from sq_online" in sql.lower()
    assert "from sq_store" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src_online as select * from (values (1, 10.50)) t(order_id, amount)"
        )
        con.execute(
            "create table src_store as select * from (values (2, 25.00)) t(order_id, amount)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [(1, 10.5), (2, 25.0)]
    finally:
        con.close()


def test_union_connector_into_output_only_port_still_fails_closed() -> None:
    mapping = MappingIR(
        source_file="uni_bad_out.xml",
        source_sha256="2" * 64,
        folder_name="F",
        mapping_name="m_uni_bad_out",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[PortIR(name="ID", datatype="integer", precision=10, port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    PortIR(name="ID", datatype="integer", precision=10, port_type="INPUT/OUTPUT")
                ],
            ),
            NodeIR(
                instance_name="UNI",
                transformation_name="UNI",
                node_type="Union Transformation",
                attributes={"group_type:OUTPUT": "OUTPUT", "group_type:G1": "INPUT"},
                ports=[
                    PortIR(
                        name="ID",
                        datatype="integer",
                        precision=10,
                        port_type="OUTPUT",
                        group_name="OUTPUT",
                    ),
                    PortIR(
                        name="ID1",
                        datatype="integer",
                        precision=10,
                        port_type="INPUT",
                        group_name="G1",
                        ref_field="ID",
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[PortIR(name="ID", datatype="integer", precision=10, port_type="INPUT")],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ", to_field="ID"),
            ConnectorIR(from_instance="SQ", from_field="ID", to_instance="UNI", to_field="ID"),
            ConnectorIR(from_instance="UNI", from_field="ID", to_instance="TGT", to_field="ID"),
        ],
    )
    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(
        d.code == "INF-GEN-006" and "non-INPUT port" in d.message for d in res.diagnostics
    )


# ---------------------------------------------------------------------------
# 5. Rank Port & Sort Key field attributes + Custom Transformation templates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("child_tag", ["TRANSFORMFIELDATTR", "FIELDATTRIBUTE"])
def test_rank_port_and_sorter_sort_key_field_attribute_fallbacks(
    tmp_path: Path,
    child_tag: str,
) -> None:
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="SALES" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_SALES" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="REGION" DATATYPE="varchar2" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="REP_NAME" DATATYPE="varchar2" PRECISION="40" SCALE="0"/>
        <SOURCEFIELD NAME="REVENUE" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TGT_TOP_REPS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="REGION" DATATYPE="varchar2" PRECISION="20" SCALE="0"/>
        <TARGETFIELD NAME="REP_NAME" DATATYPE="varchar2" PRECISION="40" SCALE="0"/>
        <TARGETFIELD NAME="REVENUE" DATATYPE="number(p,s)" PRECISION="10" SCALE="2"/>
        <TARGETFIELD NAME="RNK_IDX" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_rank_and_sort">
        <TRANSFORMATION NAME="SQ_SALES" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="REP_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="REVENUE" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="SRT_SALES" TYPE="Sorter">
          <TRANSFORMFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" ISSORTKEY="NO">
            <{child_tag} NAME="Sort Key" VALUE="YES"/>
            <{child_tag} NAME="Sort Direction" VALUE="DESCENDING"/>
          </TRANSFORMFIELD>
          <TRANSFORMFIELD NAME="REP_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" ISSORTKEY="NO" SORTDIRECTION="ASCENDING"/>
          <TRANSFORMFIELD NAME="REVENUE" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="RNK_REV" TYPE="Rank">
          <TRANSFORMFIELD NAME="RANKINDEX" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="OUTPUT" EXPRESSION="RANKINDEX" EXPRESSIONTYPE="RANKINDEX"/>
          <TRANSFORMFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" EXPRESSION="REGION" EXPRESSIONTYPE="GROUPBY"/>
          <TRANSFORMFIELD NAME="REP_NAME" DATATYPE="string" PRECISION="40" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" EXPRESSION="REP_NAME" EXPRESSIONTYPE="GENERAL"/>
          <TRANSFORMFIELD NAME="REVENUE" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT" EXPRESSION="REVENUE" EXPRESSIONTYPE="GENERAL"
                          RANKPORT="NO">
            <{child_tag} NAME="Rank Port" VALUE="YES"/>
          </TRANSFORMFIELD>
          <TABLEATTRIBUTE NAME="Top/Bottom" VALUE="Top"/>
          <TABLEATTRIBUTE NAME="Number of Ranks" VALUE="1"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_SALES" TRANSFORMATION_NAME="SRC_SALES"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_SALES" TRANSFORMATION_NAME="SQ_SALES"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_SALES"/>
        </INSTANCE>
        <INSTANCE NAME="SRT_SALES" TRANSFORMATION_NAME="SRT_SALES"
                  TRANSFORMATION_TYPE="Sorter" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="RNK_REV" TRANSFORMATION_NAME="RNK_REV"
                  TRANSFORMATION_TYPE="Rank" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_TOP_REPS" TRANSFORMATION_NAME="TGT_TOP_REPS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="REGION"
                   TOINSTANCE="SQ_SALES" TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="REP_NAME"
                   TOINSTANCE="SQ_SALES" TOFIELD="REP_NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="REVENUE"
                   TOINSTANCE="SQ_SALES" TOFIELD="REVENUE"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="REGION"
                   TOINSTANCE="SRT_SALES" TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="REP_NAME"
                   TOINSTANCE="SRT_SALES" TOFIELD="REP_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="REVENUE"
                   TOINSTANCE="SRT_SALES" TOFIELD="REVENUE"/>
        <CONNECTOR FROMINSTANCE="SRT_SALES" FROMFIELD="REGION"
                   TOINSTANCE="RNK_REV" TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="SRT_SALES" FROMFIELD="REP_NAME"
                   TOINSTANCE="RNK_REV" TOFIELD="REP_NAME"/>
        <CONNECTOR FROMINSTANCE="SRT_SALES" FROMFIELD="REVENUE"
                   TOINSTANCE="RNK_REV" TOFIELD="REVENUE"/>
        <CONNECTOR FROMINSTANCE="RNK_REV" FROMFIELD="REGION"
                   TOINSTANCE="TGT_TOP_REPS" TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="RNK_REV" FROMFIELD="REP_NAME"
                   TOINSTANCE="TGT_TOP_REPS" TOFIELD="REP_NAME"/>
        <CONNECTOR FROMINSTANCE="RNK_REV" FROMFIELD="REVENUE"
                   TOINSTANCE="TGT_TOP_REPS" TOFIELD="REVENUE"/>
        <CONNECTOR FROMINSTANCE="RNK_REV" FROMFIELD="RANKINDEX"
                   TOINSTANCE="TGT_TOP_REPS" TOFIELD="RNK_IDX"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    corpus = _ingest_xml(tmp_path, f"rank_sort_{child_tag}.xml", xml)
    mapping = corpus.mappings[0]

    srt = next(n for n in mapping.nodes if n.instance_name == "SRT_SALES")
    srt_ports = {p.name: p for p in srt.ports}
    assert srt_ports["REGION"].sort_key is True
    assert srt_ports["REGION"].sort_direction == "DESCENDING"
    assert srt_ports["REGION"].field_attributes["Sort Key"] == "YES"
    assert srt_ports["REP_NAME"].sort_key is False
    assert srt_ports["REP_NAME"].sort_direction is None

    rnk = next(n for n in mapping.nodes if n.instance_name == "RNK_REV")
    rnk_ports = {p.name: p for p in rnk.ports}
    assert rnk_ports["REVENUE"].rank_port is True
    assert rnk_ports["REVENUE"].field_attributes["Rank Port"] == "YES"
    assert rnk_ports["REP_NAME"].rank_port is False

    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "order by revenue desc nulls last" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src_sales as select * from (values "
            "('EAST', 'Zoe', 100.00), "
            "('EAST', 'Amy', 450.00), "
            "('WEST', 'Bob', 300.00), "
            "('WEST', 'Cal', 200.00)) t(region, rep_name, revenue)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [("EAST", "Amy", 450, 1), ("WEST", "Bob", 300, 1)]
    finally:
        con.close()


@pytest.mark.parametrize(
    ("template_name", "expected_type", "expected_route", "expected_trigger", "expected_code"),
    [
        ("Java", "Java Transformation", "MANUAL_REDESIGN", "JAVA_TRANSFORMATION", "INF-GEN-001"),
        (
            "Java Transformation",
            "Java Transformation",
            "MANUAL_REDESIGN",
            "JAVA_TRANSFORMATION",
            "INF-GEN-001",
        ),
        ("HTTP", "HTTP Transformation", "OFFLOAD_ETL", "XML_OR_HTTP_MEDIATION", "INF-ANA-003"),
        (
            "HTTP Transformation",
            "HTTP Transformation",
            "OFFLOAD_ETL",
            "XML_OR_HTTP_MEDIATION",
            "INF-ANA-003",
        ),
        ("SQL", "SQL Transformation", "MANUAL_REDESIGN", "SQL_TRANSFORMATION", "INF-GEN-001"),
        (
            "SQL Transformation",
            "SQL Transformation",
            "MANUAL_REDESIGN",
            "SQL_TRANSFORMATION",
            "INF-GEN-001",
        ),
        (
            "Unstructured Data",
            "Unstructured Data Transformation",
            "OFFLOAD_ETL",
            "XML_OR_HTTP_MEDIATION",
            "INF-ANA-003",
        ),
        (
            "Data Masking",
            "Data Masking Transformation",
            "MANUAL_REDESIGN",
            "DATA_MASKING_TRANSFORMATION",
            "INF-GEN-001",
        ),
        (
            "Web Services Consumer",
            "Web Services Consumer",
            "OFFLOAD_ETL",
            "XML_OR_HTTP_MEDIATION",
            "INF-ANA-003",
        ),
    ],
)
def test_custom_transformation_templates_unwrap_and_route_accurately(
    tmp_path: Path,
    template_name: str,
    expected_type: str,
    expected_route: str,
    expected_trigger: str,
    expected_code: str,
) -> None:
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1" DATABASETYPE="Oracle">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="ORA_S">
        <SOURCEFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="number(p,s)" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_ct_test">
        <TRANSFORMATION NAME="SQ_A" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="CT_NODE" TYPE="Custom Transformation"
                        TEMPLATENAME="{template_name}">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_A" TRANSFORMATION_NAME="SQ_A"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
        </INSTANCE>
        <INSTANCE NAME="CT_NODE" TRANSFORMATION_NAME="CT_NODE"
                  TRANSFORMATION_TYPE="Custom Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_A" TRANSFORMATION_NAME="TGT_A"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_A" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="ID" TOINSTANCE="CT_NODE" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="CT_NODE" FROMFIELD="ID" TOINSTANCE="TGT_A" TOFIELD="ID"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    corpus = _ingest_xml(tmp_path, f"ct_{template_name.replace(' ', '_').lower()}.xml", xml)
    mapping = corpus.mappings[0]
    node = next(n for n in mapping.nodes if n.instance_name == "CT_NODE")
    assert node.node_type == expected_type
    assert node.attributes["template_name"] == template_name

    assessment, diags = assess_mapping(mapping)
    assert assessment.route == expected_route
    assert expected_trigger in assessment.triggers
    assert "CUSTOM_TRANSFORMATION" not in assessment.triggers
    assert any(d.code == expected_code for d in diags), [d.code for d in diags]

    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(d.code == "INF-GEN-006" for d in res.diagnostics)
