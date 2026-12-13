from __future__ import annotations

from pathlib import Path

import pytest
from cli_pipeline_harness import run_cli_pipeline
from test_issue40_session_settings import _run_pipeline


def _esc(text: str) -> str:
    return (
        text.replace("&", "&amp;").replace('"', "&quot;").replace("<", "&lt;").replace(">", "&gt;")
    )


def _flag_xml(
    *,
    flag_expr: str,
    upd_expr: str,
    treat: str = "Data driven",
    flag_to_target: bool = False,
    tgt_attrs: dict[str, str] | None = None,
) -> str:
    attrs = tgt_attrs or {
        "Insert": "YES",
        "Update as Update": "YES",
        "Update as Insert": "NO",
        "Update else Insert": "NO",
        "Delete": "YES",
        "Truncate target table option": "NO",
    }
    tgt_attr_xml = "\n            ".join(
        f'<ATTRIBUTE NAME="{k}" VALUE="{_esc(v)}"/>' for k, v in attrs.items()
    )
    flag_tgt_field = (
        '<TARGETFIELD NAME="FLAG_OUT" DATATYPE="integer" PRECISION="10" SCALE="0" '
        'NULLABLE="NULL"/>'
        if flag_to_target
        else ""
    )
    flag_tgt_conn = (
        '<CONNECTOR FROMINSTANCE="UPD_INV" FROMFIELD="UPD_FLAG" TOINSTANCE="FACT_INV" '
        'TOFIELD="FLAG_OUT"/>'
        if flag_to_target
        else ""
    )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="INV_SRC" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <SOURCEFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                     NULLABLE="NULL"/>
      </SOURCE>
      <TARGET NAME="FACT_INV" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                     NULLABLE="NULL"/>
        {flag_tgt_field}
      </TARGET>
      <MAPPING NAME="m_inv">
        <TRANSFORMATION NAME="SQ_INV" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="EXP_FLAG" TYPE="Expression">
          <TRANSFORMFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT" EXPRESSION="INV_ID"/>
          <TRANSFORMFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT" EXPRESSION="INV_AMT"/>
          <TRANSFORMFIELD NAME="UPD_FLAG" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="OUTPUT" EXPRESSION="{_esc(flag_expr)}"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="UPD_INV" TYPE="Update Strategy">
          <TRANSFORMFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="UPD_FLAG" DATATYPE="integer" PRECISION="10" SCALE="0"
                          PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Update Strategy Expression" VALUE="{_esc(upd_expr)}"/>
          <TABLEATTRIBUTE NAME="Forward Rejected Rows" VALUE="YES"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INV_SRC" TRANSFORMATION_NAME="INV_SRC"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_INV" TRANSFORMATION_NAME="SQ_INV"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="INV_SRC"/>
        </INSTANCE>
        <INSTANCE NAME="EXP_FLAG" TRANSFORMATION_NAME="EXP_FLAG"
                  TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="UPD_INV" TRANSFORMATION_NAME="UPD_INV"
                  TRANSFORMATION_TYPE="Update Strategy" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FACT_INV" TRANSFORMATION_NAME="FACT_INV"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="INV_SRC" FROMFIELD="INV_ID" TOINSTANCE="SQ_INV"
                   TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="INV_SRC" FROMFIELD="INV_AMT" TOINSTANCE="SQ_INV"
                   TOFIELD="INV_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_INV" FROMFIELD="INV_ID" TOINSTANCE="EXP_FLAG"
                   TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_INV" FROMFIELD="INV_AMT" TOINSTANCE="EXP_FLAG"
                   TOFIELD="INV_AMT"/>
        <CONNECTOR FROMINSTANCE="EXP_FLAG" FROMFIELD="INV_ID" TOINSTANCE="UPD_INV"
                   TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="EXP_FLAG" FROMFIELD="INV_AMT" TOINSTANCE="UPD_INV"
                   TOFIELD="INV_AMT"/>
        <CONNECTOR FROMINSTANCE="EXP_FLAG" FROMFIELD="UPD_FLAG" TOINSTANCE="UPD_INV"
                   TOFIELD="UPD_FLAG"/>
        <CONNECTOR FROMINSTANCE="UPD_INV" FROMFIELD="INV_ID" TOINSTANCE="FACT_INV"
                   TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="UPD_INV" FROMFIELD="INV_AMT" TOINSTANCE="FACT_INV"
                   TOFIELD="INV_AMT"/>
        {flag_tgt_conn}
      </MAPPING>
      <WORKFLOW NAME="wf_inv">
        <SESSION NAME="s_m_inv" MAPPINGNAME="m_inv">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="{treat}"/>
          <SESSIONEXTENSION NAME="Relational Writer" SINSTANCENAME="FACT_INV" TYPE="WRITER">
            {tgt_attr_xml}
          </SESSIONEXTENSION>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_m_inv" TASKNAME="s_m_inv" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_inv"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def _errors(out: dict) -> list[str]:
    return [d.message for d in out["result"].diagnostics if d.severity.value == "ERROR"]


def test_port_computed_numeric_reject_flag_blocks_cli_e2e(tmp_path: Path) -> None:
    xml_path = tmp_path / "inv.xml"
    xml_path.write_text(
        _flag_xml(flag_expr="IIF(INV_AMT < 0, 3, 0)", upd_expr="UPD_FLAG"), encoding="utf-8"
    )
    run = run_cli_pipeline(xml_path, tmp_path / "work", dialect="oracle")
    assert run.status() != "CONVERTED"
    blockers = [d["message"] for d in run.diagnostics(code="INF-GEN-006", severity="ERROR")]
    assert any("REJECT" in m and "UPD_FLAG" in m for m in blockers), blockers


@pytest.mark.parametrize(
    "flag_expr",
    [
        "IIF(INV_AMT < 0, DD_REJECT, DD_INSERT)",
        "DECODE(TRUE, INV_AMT < 0, DD_REJECT, DD_INSERT)",
        "IIF(INV_AMT < 0, 3)",
    ],
)
def test_dd_constants_and_numeric_flags_in_expression_port_are_traced(
    tmp_path: Path, flag_expr: str
) -> None:
    out = _run_pipeline(tmp_path, _flag_xml(flag_expr=flag_expr, upd_expr="UPD_FLAG"))
    errors = _errors(out)
    assert any("REJECT" in m for m in errors), errors
    assert out["mart"] is None or "materialized='table'" not in out["mart"].content


def test_traced_insert_update_flags_from_port_become_upsert(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _flag_xml(flag_expr="IIF(INV_AMT > 100, DD_UPDATE, DD_INSERT)", upd_expr="UPD_FLAG"),
    )
    assert not _errors(out), _errors(out)
    sql = out["mart"].content
    assert "incremental_strategy='merge'" in sql
    assert 'unique_key=["inv_id"]' in sql


@pytest.mark.parametrize(
    ("upd_expr", "blocked"),
    [("3", True), ("DD_REJECT", True), ("0", False), ("(DD_INSERT)", False)],
)
def test_numeric_and_constant_update_strategy_expressions(
    tmp_path: Path, upd_expr: str, blocked: bool
) -> None:
    out = _run_pipeline(tmp_path, _flag_xml(flag_expr="0", upd_expr=upd_expr))
    errors = _errors(out)
    assert bool([m for m in errors if "REJECT" in m]) is blocked, errors


@pytest.mark.parametrize(
    "upd_expr",
    [
        "INV_AMT",
        "UPD_FLAG + 1",
        "IIF(INV_AMT < 0, UPD_FLAG, 7)",
        "DECODE(INV_AMT, 1, DD_UPDATE)",
        "$$LOAD_FLAG",
    ],
)
def test_untraceable_update_strategy_expression_blocks(tmp_path: Path, upd_expr: str) -> None:
    out = _run_pipeline(tmp_path, _flag_xml(flag_expr="0", upd_expr=upd_expr))
    errors = _errors(out)
    assert any("Update Strategy" in m and "flag" in m for m in errors), errors


def test_dd_constant_in_expression_port_is_translated_not_leaked(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _flag_xml(
            flag_expr="IIF(INV_AMT > 100, DD_UPDATE, DD_INSERT)",
            upd_expr="UPD_FLAG",
            flag_to_target=True,
        ),
    )
    sql = out["mart"].content
    assert "dd_update" not in sql.lower() and "dd_insert" not in sql.lower()
    assert "then 1" in sql.lower() and "else 0" in sql.lower()


def test_non_data_driven_session_ignores_update_strategy_flags(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _flag_xml(flag_expr="IIF(INV_AMT < 0, 3, 0)", upd_expr="UPD_FLAG", treat="Insert"),
    )
    assert not [m for m in _errors(out) if "flag" in m], _errors(out)
