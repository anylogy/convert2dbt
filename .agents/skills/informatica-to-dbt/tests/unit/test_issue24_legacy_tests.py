from __future__ import annotations

import io
import json
import os
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from combined_project import assert_project_contains, convert_exports
from signing_helpers import approve_proposal_file, enable_test_trust

from inf2dbt.cli import main
from inf2dbt.convert.dbt_emitter import merge_with_existing_project_files, write_emitted_files
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.legacy_tests import (
    LiteralConstraint,
    extract_literal_constraints,
    extract_target_accepted_values,
)
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy
from inf2dbt.validate.dbt_validator import (
    DbtValidationResult,
    find_dbt_executable,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.static_validator import validate_emitted_files, validate_project_directory

DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
    "DBT_DISABLE_VERSION_CHECK": "true",
}


def _p(
    name: str,
    ptype: str = "INPUT/OUTPUT",
    dt: str = "string",
    **kw: Any,
) -> PortIR:
    return PortIR(
        name=name,
        datatype=dt,
        port_type=ptype,
        precision=kw.pop("precision", 20),
        **kw,
    )


def _c(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    err = io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = main(argv)
    raw = out.getvalue().strip()
    return rc, json.loads(raw) if raw else {}


def _approve_proposals(prop_dir: Path) -> None:
    for prop_file in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(prop_file)


def _convert_xml_e2e(
    xml_text: str,
    work_dir: Path,
    *,
    filename: str = "fixture.xml",
    target_dialect: str = "duckdb",
) -> tuple[Path, Path, dict[str, Any]]:
    xml_path = work_dir / filename
    xml_path.write_text(xml_text, encoding="utf-8")
    ir_dir = work_dir / "ir"
    prop_dir = work_dir / "proposals"
    dbt_dir = work_dir / f"dbt_{target_dialect}"
    state_db = work_dir / "state.db"

    rc_ing, ing = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 0, ing

    rc_prop, prop = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0, prop
    _approve_proposals(prop_dir)

    rc_conv, conv = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--schema-freeze",
            "true",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_conv == 0, conv
    return dbt_dir, ir_dir, conv


def _run_dbt_cmd(
    dbt_dir: Path,
    duckdb_path: Path,
    profiles_dir: Path,
    subcmd: list[str],
    *,
    deps: bool = True,
) -> subprocess.CompletedProcess[str]:
    dbt_exe = find_dbt_executable(None)
    assert dbt_exe is not None, "dbt-core v1 executable must be installed"
    profiles_dir.mkdir(parents=True, exist_ok=True)
    proj = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    (profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                proj["profile"]: {
                    "target": "dev",
                    "outputs": {
                        "dev": {
                            "type": "duckdb",
                            "path": str(duckdb_path),
                            "schema": "dbt_target",
                            "threads": 1,
                        }
                    },
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    if deps:
        proc = subprocess.run(
            [dbt_exe, "deps", "--project-dir", str(dbt_dir), "--profiles-dir", str(profiles_dir)],
            env=DBT_OFFLINE_ENV,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"dbt deps failed:\n{proc.stdout}\n{proc.stderr}"
    return subprocess.run(
        [dbt_exe, *subcmd, "--project-dir", str(dbt_dir), "--profiles-dir", str(profiles_dir)],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )


def _routed_router_xml() -> str:
    return """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2026 00:00:00" REPOSITORY_VERSION="187.96">
  <REPOSITORY NAME="REPO" VERSION="187" CODEPAGE="UTF-8" DATABASETYPE="Oracle">
    <FOLDER NAME="SALES" GROUP="" OWNER="admin" SHARED="NOTSHARED">
      <SOURCE BUSINESSNAME="" DATABASETYPE="Oracle" DBDNAME="SRC_DB" NAME="ORDERS_SRC"
              OWNERNAME="SALES_SRC" OBJECTVERSION="1">
        <SOURCEFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="ORDER_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="STATUS" NULLABLE="NULL" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD DATATYPE="integer" FIELDNUMBER="3" KEYTYPE="NOT A KEY"
                     NAME="TIER_CD" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET BUSINESSNAME="" DATABASETYPE="Oracle" NAME="TGT_ACTIVE_ORDERS" OBJECTVERSION="1">
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="ORDER_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="ORDER_STATUS" NULLABLE="NOTNULL" PRECISION="20" SCALE="0"/>
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="3" KEYTYPE="NOT A KEY"
                     NAME="TIER_CD" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </TARGET>
      <TARGET BUSINESSNAME="" DATABASETYPE="Oracle" NAME="TGT_REJECT_ORDERS" OBJECTVERSION="1">
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="ORDER_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="ORDER_STATUS" NULLABLE="NULL" PRECISION="20" SCALE="0"/>
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="3" KEYTYPE="NOT A KEY"
                     NAME="TIER_CD" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_route_orders" ISVALID="YES">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier" OBJECTVERSION="1">
          <TRANSFORMFIELD DATATYPE="integer" NAME="ORDER_ID" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="STATUS" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="20" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" NAME="TIER_CD" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="RTR_ORDERS" TYPE="Router" OBJECTVERSION="1">
          <GROUP NAME="INPUT" TYPE="INPUT"/>
          <GROUP NAME="ACTIVE" TYPE="OUTPUT"
                 EXPRESSION="STATUS IN ('OPEN', 'PENDING') AND TIER_CD IN (1, 2)"/>
          <GROUP NAME="DEFAULT1" TYPE="OUTPUT/DEFAULT"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="INPUT" NAME="ORDER_ID"
                          PORTTYPE="INPUT" PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="INPUT" NAME="STATUS"
                          PORTTYPE="INPUT" PRECISION="20" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="INPUT" NAME="TIER_CD"
                          PORTTYPE="INPUT" PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="ACTIVE" NAME="ORDER_ID1"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="ORDER_ID"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="ACTIVE" NAME="STATUS1"
                          PORTTYPE="OUTPUT" PRECISION="20" SCALE="0" REF_FIELD="STATUS"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="ACTIVE" NAME="TIER_CD1"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="TIER_CD"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="DEFAULT1" NAME="ORDER_ID2"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="ORDER_ID"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="DEFAULT1" NAME="STATUS2"
                          PORTTYPE="OUTPUT" PRECISION="20" SCALE="0" REF_FIELD="STATUS"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="DEFAULT1" NAME="TIER_CD2"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="TIER_CD"/>
        </TRANSFORMATION>
        <INSTANCE NAME="ORDERS_SRC" TRANSFORMATION_NAME="ORDERS_SRC"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="SRC_DB"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="ORDERS_SRC"/>
        </INSTANCE>
        <INSTANCE NAME="RTR_ORDERS" TRANSFORMATION_NAME="RTR_ORDERS"
                  TRANSFORMATION_TYPE="Router" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_ACTIVE_ORDERS" TRANSFORMATION_NAME="TGT_ACTIVE_ORDERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <INSTANCE NAME="TGT_REJECT_ORDERS" TRANSFORMATION_NAME="TGT_REJECT_ORDERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="ORDERS_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="ORDER_ID" TOINSTANCE="SQ_ORDERS"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="ORDERS_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="STATUS" TOINSTANCE="SQ_ORDERS"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="STATUS"/>
        <CONNECTOR FROMINSTANCE="ORDERS_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="TIER_CD" TOINSTANCE="SQ_ORDERS"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="TIER_CD"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="ORDER_ID" TOINSTANCE="RTR_ORDERS"
                   TOINSTANCETYPE="Router" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="STATUS" TOINSTANCE="RTR_ORDERS"
                   TOINSTANCETYPE="Router" TOFIELD="STATUS"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="TIER_CD" TOINSTANCE="RTR_ORDERS"
                   TOINSTANCETYPE="Router" TOFIELD="TIER_CD"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="ORDER_ID1" TOINSTANCE="TGT_ACTIVE_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="STATUS1" TOINSTANCE="TGT_ACTIVE_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="ORDER_STATUS"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="TIER_CD1" TOINSTANCE="TGT_ACTIVE_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="TIER_CD"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="ORDER_ID2" TOINSTANCE="TGT_REJECT_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="STATUS2" TOINSTANCE="TGT_REJECT_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="ORDER_STATUS"/>
        <CONNECTOR FROMINSTANCE="RTR_ORDERS" FROMINSTANCETYPE="Router"
                   FROMFIELD="TIER_CD2" TOINSTANCE="TGT_REJECT_ORDERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="TIER_CD"/>
      </MAPPING>
      <WORKFLOW NAME="wf_route_orders" ISENABLED="YES">
        <TASK NAME="Start" TASKTYPE="Start"/>
        <SESSION NAME="s_m_route_orders" MAPPINGNAME="m_route_orders" ISVALID="YES">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_m_route_orders" TASKNAME="s_m_route_orders"
                      TASKTYPE="Session" FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_route_orders"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def _unrouted_router_xml() -> str:
    return """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2026 00:00:00" REPOSITORY_VERSION="187.96">
  <REPOSITORY NAME="REPO" VERSION="187" CODEPAGE="UTF-8" DATABASETYPE="Oracle">
    <FOLDER NAME="BILLING" GROUP="" OWNER="admin" SHARED="NOTSHARED">
      <SOURCE BUSINESSNAME="" DATABASETYPE="Oracle" DBDNAME="BILL_SRC" NAME="EVENTS_SRC"
              OWNERNAME="BILL_SRC" OBJECTVERSION="1">
        <SOURCEFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="EVENT_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="REC_TYPE" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET BUSINESSNAME="" DATABASETYPE="Oracle" NAME="TGT_HEADERS" OBJECTVERSION="1">
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="EVENT_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="REC_TYPE" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
      </TARGET>
      <TARGET BUSINESSNAME="" DATABASETYPE="Oracle" NAME="TGT_DETAILS" OBJECTVERSION="1">
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="EVENT_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="NOT A KEY"
                     NAME="REC_TYPE" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_split_events" ISVALID="YES">
        <TRANSFORMATION NAME="SQ_EVENTS" TYPE="Source Qualifier" OBJECTVERSION="1">
          <TRANSFORMFIELD DATATYPE="integer" NAME="EVENT_ID" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="REC_TYPE" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="RTR_REC_TYPE" TYPE="Router" OBJECTVERSION="1">
          <GROUP NAME="INPUT" TYPE="INPUT"/>
          <GROUP NAME="HDR" TYPE="OUTPUT" EXPRESSION="REC_TYPE = 'H'"/>
          <GROUP NAME="DTL" TYPE="OUTPUT" EXPRESSION="REC_TYPE = 'D' OR REC_TYPE = 'T'"/>
          <GROUP NAME="DEFAULT1" TYPE="OUTPUT/DEFAULT"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="INPUT" NAME="EVENT_ID"
                          PORTTYPE="INPUT" PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="INPUT" NAME="REC_TYPE"
                          PORTTYPE="INPUT" PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="HDR" NAME="EVENT_ID1"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="EVENT_ID"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="HDR" NAME="REC_TYPE1"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="REC_TYPE"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="DTL" NAME="EVENT_ID2"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="EVENT_ID"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="DTL" NAME="REC_TYPE2"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="REC_TYPE"/>
          <TRANSFORMFIELD DATATYPE="integer" GROUP="DEFAULT1" NAME="EVENT_ID3"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="EVENT_ID"/>
          <TRANSFORMFIELD DATATYPE="string" GROUP="DEFAULT1" NAME="REC_TYPE3"
                          PORTTYPE="OUTPUT" PRECISION="10" SCALE="0" REF_FIELD="REC_TYPE"/>
        </TRANSFORMATION>
        <INSTANCE NAME="EVENTS_SRC" TRANSFORMATION_NAME="EVENTS_SRC"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="BILL_SRC"/>
        <INSTANCE NAME="SQ_EVENTS" TRANSFORMATION_NAME="SQ_EVENTS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="EVENTS_SRC"/>
        </INSTANCE>
        <INSTANCE NAME="RTR_REC_TYPE" TRANSFORMATION_NAME="RTR_REC_TYPE"
                  TRANSFORMATION_TYPE="Router" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_HEADERS" TRANSFORMATION_NAME="TGT_HEADERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <INSTANCE NAME="TGT_DETAILS" TRANSFORMATION_NAME="TGT_DETAILS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="EVENTS_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="EVENT_ID" TOINSTANCE="SQ_EVENTS"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="EVENT_ID"/>
        <CONNECTOR FROMINSTANCE="EVENTS_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="REC_TYPE" TOINSTANCE="SQ_EVENTS"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="SQ_EVENTS" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="EVENT_ID" TOINSTANCE="RTR_REC_TYPE"
                   TOINSTANCETYPE="Router" TOFIELD="EVENT_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_EVENTS" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="REC_TYPE" TOINSTANCE="RTR_REC_TYPE"
                   TOINSTANCETYPE="Router" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="RTR_REC_TYPE" FROMINSTANCETYPE="Router"
                   FROMFIELD="EVENT_ID1" TOINSTANCE="TGT_HEADERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="EVENT_ID"/>
        <CONNECTOR FROMINSTANCE="RTR_REC_TYPE" FROMINSTANCETYPE="Router"
                   FROMFIELD="REC_TYPE1" TOINSTANCE="TGT_HEADERS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="RTR_REC_TYPE" FROMINSTANCETYPE="Router"
                   FROMFIELD="EVENT_ID2" TOINSTANCE="TGT_DETAILS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="EVENT_ID"/>
        <CONNECTOR FROMINSTANCE="RTR_REC_TYPE" FROMINSTANCETYPE="Router"
                   FROMFIELD="REC_TYPE2" TOINSTANCE="TGT_DETAILS"
                   TOINSTANCETYPE="Target Definition" TOFIELD="REC_TYPE"/>
      </MAPPING>
      <WORKFLOW NAME="wf_split_events" ISENABLED="YES">
        <TASK NAME="Start" TASKTYPE="Start"/>
        <SESSION NAME="s_m_split_events" MAPPINGNAME="m_split_events" ISVALID="YES">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_m_split_events" TASKNAME="s_m_split_events"
                      TASKTYPE="Session" FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_split_events"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def _filter_composite_pk_xml() -> str:
    filter_cond = (
        "IN(CURRENCY_CD, 'USD', 'EUR') AND REC_TYPE = '*D' "
        "AND BOOK_NO IN (10, 20)&#10;--REC_TYPE = '*H'"
    )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2026 00:00:00" REPOSITORY_VERSION="187.96">
  <REPOSITORY NAME="REPO" VERSION="187" CODEPAGE="UTF-8" DATABASETYPE="Oracle">
    <FOLDER NAME="FINANCE" GROUP="" OWNER="admin" SHARED="NOTSHARED">
      <SOURCE BUSINESSNAME="" DATABASETYPE="Oracle" DBDNAME="FIN_SRC" NAME="LEDGER_SRC"
              OWNERNAME="FIN_SRC" OBJECTVERSION="1">
        <SOURCEFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="ACCT_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="PRIMARY KEY"
                     NAME="CURRENCY_CD" NULLABLE="NOTNULL" PRECISION="3" SCALE="0"/>
        <SOURCEFIELD DATATYPE="string" FIELDNUMBER="3" KEYTYPE="NOT A KEY"
                     NAME="REC_TYPE" NULLABLE="NULL" PRECISION="4" SCALE="0"/>
        <SOURCEFIELD DATATYPE="integer" FIELDNUMBER="4" KEYTYPE="NOT A KEY"
                     NAME="BOOK_NO" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET BUSINESSNAME="" DATABASETYPE="Oracle" NAME="FCT_LEDGER_FILTERED" OBJECTVERSION="1">
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="1" KEYTYPE="PRIMARY KEY"
                     NAME="ACCT_ID" NULLABLE="NOTNULL" PRECISION="10" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="2" KEYTYPE="PRIMARY KEY"
                     NAME="CURRENCY_CD" NULLABLE="NOTNULL" PRECISION="3" SCALE="0"/>
        <TARGETFIELD DATATYPE="string" FIELDNUMBER="3" KEYTYPE="NOT A KEY"
                     NAME="REC_TYPE" NULLABLE="NOTNULL" PRECISION="4" SCALE="0"/>
        <TARGETFIELD DATATYPE="integer" FIELDNUMBER="4" KEYTYPE="NOT A KEY"
                     NAME="BOOK_NO" NULLABLE="NULL" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_filter_ledger" ISVALID="YES">
        <TRANSFORMATION NAME="SQ_LEDGER" TYPE="Source Qualifier" OBJECTVERSION="1">
          <TRANSFORMFIELD DATATYPE="integer" NAME="ACCT_ID" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="CURRENCY_CD" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="3" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="REC_TYPE" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="4" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" NAME="BOOK_NO" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="FIL_DOMAIN" TYPE="Filter" OBJECTVERSION="1">
          <TABLEATTRIBUTE NAME="Filter Condition" VALUE="{filter_cond}"/>
          <TRANSFORMFIELD DATATYPE="integer" NAME="ACCT_ID" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="CURRENCY_CD" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="3" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="string" NAME="REC_TYPE" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="4" SCALE="0"/>
          <TRANSFORMFIELD DATATYPE="integer" NAME="BOOK_NO" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <INSTANCE NAME="LEDGER_SRC" TRANSFORMATION_NAME="LEDGER_SRC"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="FIN_SRC"/>
        <INSTANCE NAME="SQ_LEDGER" TRANSFORMATION_NAME="SQ_LEDGER"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="LEDGER_SRC"/>
        </INSTANCE>
        <INSTANCE NAME="FIL_DOMAIN" TRANSFORMATION_NAME="FIL_DOMAIN"
                  TRANSFORMATION_TYPE="Filter" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FCT_LEDGER_FILTERED" TRANSFORMATION_NAME="FCT_LEDGER_FILTERED"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="LEDGER_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="ACCT_ID" TOINSTANCE="SQ_LEDGER"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="ACCT_ID"/>
        <CONNECTOR FROMINSTANCE="LEDGER_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="CURRENCY_CD" TOINSTANCE="SQ_LEDGER"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="CURRENCY_CD"/>
        <CONNECTOR FROMINSTANCE="LEDGER_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="REC_TYPE" TOINSTANCE="SQ_LEDGER"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="LEDGER_SRC" FROMINSTANCETYPE="Source Definition"
                   FROMFIELD="BOOK_NO" TOINSTANCE="SQ_LEDGER"
                   TOINSTANCETYPE="Source Qualifier" TOFIELD="BOOK_NO"/>
        <CONNECTOR FROMINSTANCE="SQ_LEDGER" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="ACCT_ID" TOINSTANCE="FIL_DOMAIN"
                   TOINSTANCETYPE="Filter" TOFIELD="ACCT_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_LEDGER" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="CURRENCY_CD" TOINSTANCE="FIL_DOMAIN"
                   TOINSTANCETYPE="Filter" TOFIELD="CURRENCY_CD"/>
        <CONNECTOR FROMINSTANCE="SQ_LEDGER" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="REC_TYPE" TOINSTANCE="FIL_DOMAIN"
                   TOINSTANCETYPE="Filter" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="SQ_LEDGER" FROMINSTANCETYPE="Source Qualifier"
                   FROMFIELD="BOOK_NO" TOINSTANCE="FIL_DOMAIN"
                   TOINSTANCETYPE="Filter" TOFIELD="BOOK_NO"/>
        <CONNECTOR FROMINSTANCE="FIL_DOMAIN" FROMINSTANCETYPE="Filter"
                   FROMFIELD="ACCT_ID" TOINSTANCE="FCT_LEDGER_FILTERED"
                   TOINSTANCETYPE="Target Definition" TOFIELD="ACCT_ID"/>
        <CONNECTOR FROMINSTANCE="FIL_DOMAIN" FROMINSTANCETYPE="Filter"
                   FROMFIELD="CURRENCY_CD" TOINSTANCE="FCT_LEDGER_FILTERED"
                   TOINSTANCETYPE="Target Definition" TOFIELD="CURRENCY_CD"/>
        <CONNECTOR FROMINSTANCE="FIL_DOMAIN" FROMINSTANCETYPE="Filter"
                   FROMFIELD="REC_TYPE" TOINSTANCE="FCT_LEDGER_FILTERED"
                   TOINSTANCETYPE="Target Definition" TOFIELD="REC_TYPE"/>
        <CONNECTOR FROMINSTANCE="FIL_DOMAIN" FROMINSTANCETYPE="Filter"
                   FROMFIELD="BOOK_NO" TOINSTANCE="FCT_LEDGER_FILTERED"
                   TOINSTANCETYPE="Target Definition" TOFIELD="BOOK_NO"/>
      </MAPPING>
      <WORKFLOW NAME="wf_filter_ledger" ISENABLED="YES">
        <TASK NAME="Start" TASKTYPE="Start"/>
        <SESSION NAME="s_m_filter_ledger" MAPPINGNAME="m_filter_ledger" ISVALID="YES">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_m_filter_ledger" TASKNAME="s_m_filter_ledger"
                      TASKTYPE="Session" FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_filter_ledger"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_E2E_EXPORTS = {
    "wf_route_orders.xml": _routed_router_xml,
    "wf_split_events.xml": _unrouted_router_xml,
}

_ORDERS_CLEAN = "(1, 'OPEN', 1), (2, 'PENDING', 2)"
_ORDERS_REJECT = "(1, 'OPEN', 1), (2, 'CANCELLED', 9)"
_EVENTS_OK = "(1, 'H'), (2, 'D'), (3, 'T')"
_EVENTS_BAD = "(1, 'H'), (2, 'X'), (3, NULL)"


def _seed_sources(db_path: Path, *, orders: str, events: str) -> None:
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA src; CREATE SCHEMA bill; CREATE SCHEMA dbt_target;")
    con.execute(
        "CREATE TABLE src.ORDERS_SRC AS "
        f"SELECT * FROM (VALUES {orders}) t(order_id, status, tier_cd)"
    )
    con.execute(
        f"CREATE TABLE bill.EVENTS_SRC AS SELECT * FROM (VALUES {events}) t(event_id, rec_type)"
    )
    con.close()


@dataclass(frozen=True)
class _DuckdbRuns:
    dbt_dir: Path
    compile_rep: DbtValidationResult
    clean: subprocess.CompletedProcess[str]
    bad: subprocess.CompletedProcess[str]
    corrupt: subprocess.CompletedProcess[str]


@pytest.fixture(scope="module")
def duckdb_runs(tmp_path_factory: pytest.TempPathFactory) -> _DuckdbRuns:
    work = tmp_path_factory.mktemp("issue24_duckdb")
    with pytest.MonkeyPatch.context() as mp:
        enable_test_trust(mp)
        dbt_dir, _ = convert_exports(
            {name: build() for name, build in _E2E_EXPORTS.items()}, work / "combined"
        )
    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)

    db_clean = work / "clean.duckdb"
    _seed_sources(db_clean, orders=_ORDERS_CLEAN, events=_EVENTS_OK)
    clean = _run_dbt_cmd(dbt_dir, db_clean, work / "prof_clean", ["build"], deps=False)

    db_bad = work / "bad.duckdb"
    _seed_sources(db_bad, orders=_ORDERS_REJECT, events=_EVENTS_BAD)
    bad = _run_dbt_cmd(dbt_dir, db_bad, work / "prof_bad", ["build"], deps=False)

    active_path = dbt_dir / "models/marts/sales/tgt_active_orders.sql"
    orig_sql = active_path.read_text(encoding="utf-8")
    bad_sql = orig_sql.replace("status1 as order_status", "'CORRUPT' as order_status")
    assert bad_sql != orig_sql
    active_path.write_text(bad_sql, encoding="utf-8")
    try:
        corrupt = _run_dbt_cmd(
            dbt_dir,
            db_clean,
            work / "prof_clean",
            ["build", "--select", "tgt_active_orders"],
            deps=False,
        )
    finally:
        active_path.write_text(orig_sql, encoding="utf-8")
    return _DuckdbRuns(dbt_dir, compile_rep, clean, bad, corrupt)


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("STATUS = 'ACTIVE'", {"status": LiteralConstraint("string", ("ACTIVE",))}),
        ("'ACTIVE' = STATUS", {"status": LiteralConstraint("string", ("ACTIVE",))}),
        (
            "RECORD_TYPE_FLAG = 'D'\n\n--RECORD_TYPE_FLAG = 'H' OR",
            {"record_type_flag": LiteralConstraint("string", ("D",))},
        ),
        ("STATUS IN ('B', 'A')", {"status": LiteralConstraint("string", ("A", "B"))}),
        ("IN(STATUS, 'A', 'B')", {"status": LiteralConstraint("string", ("A", "B"))}),
        ("IN(STATUS, 'A', 'B', 1)", {"status": LiteralConstraint("string", ("A", "B"))}),
        (
            "WS_DED_REC_TYPE = '*D' OR WS_DED_REC_TYPE = '*E'",
            {"ws_ded_rec_type": LiteralConstraint("string", ("*D", "*E"))},
        ),
        (
            "STATUS = 'A' OR STATUS IN ('B', 'C')",
            {"status": LiteralConstraint("string", ("A", "B", "C"))},
        ),
        (
            "STATUS = 'ACTIVE' AND REGION IN ('US', 'EU') AND AMT > 0",
            {
                "status": LiteralConstraint("string", ("ACTIVE",)),
                "region": LiteralConstraint("string", ("EU", "US")),
            },
        ),
        (
            "STATUS IN ('A', 'B', 'C') AND STATUS IN ('B', 'C', 'D')",
            {"status": LiteralConstraint("string", ("B", "C"))},
        ),
        (
            "TIER_CD = 1",
            {"tier_cd": LiteralConstraint("numeric", (1,))},
        ),
        (
            "TIER_CD IN (-1, 0, 2)",
            {"tier_cd": LiteralConstraint("numeric", (-1, 0, 2))},
        ),
        (
            "STATUS = 'A' AND REGION = $$REGION_VAR AND CODE = $ParamCode",
            {"status": LiteralConstraint("string", ("A",))},
        ),
        (
            "STATUS = 'A' AND WF = $PMWorkflowName",
            {"status": LiteralConstraint("string", ("A",))},
        ),
    ],
)
def test_extract_literal_constraints_positive(
    expr: str, expected: dict[str, LiteralConstraint]
) -> None:
    assert extract_literal_constraints(expr) == expected


@pytest.mark.parametrize(
    "expr",
    [
        "IN(STATUS, 'A', 'B', 0)",
        "STATUS = 'A' OR OTHER = 'X'",
        "STATUS = 'A' OR AMT > 10",
        "STATUS != 'A'",
        "STATUS <> 'A'",
        "NOT (STATUS = 'A')",
        "STATUS NOT IN ('A', 'B')",
        "STATUS = 'A' AND STATUS = 'B'",
        "STATUS = $$VAR_STATUS",
        "STATUS = $ParamStatus",
        "STATUS IN ('A', $$OTHER)",
        "SUBSTR(STATUS, 1, 1) = '0'",
        "UPPER(STATUS) = 'A'",
        "STATUS = OTHER_COL",
        "VALID_FLAG = TRUE",
        "ERROR_FLAG = FALSE",
        "RATE = 1.5",
        "STATUS = 'A' OR STATUS = 1",
        "NAME = 'O''Brien'",
        "STATUS = '{{ var(\"x\") }}'",
    ],
)
def test_extract_literal_constraints_soundness_rejects_unsafe_or_unbounded(expr: str) -> None:
    assert extract_literal_constraints(expr) == {}


def test_extract_literal_constraints_skips_empty_string_on_oracle_only() -> None:
    assert extract_literal_constraints("STATUS = ''", target_dialect="oracle") == {}
    assert extract_literal_constraints("STATUS = ''", target_dialect="duckdb") == {
        "status": LiteralConstraint("string", ("",))
    }


def test_lineage_tracks_passthrough_renames_and_stops_on_mutations() -> None:
    mapping = MappingIR(
        source_file="lin.xml",
        source_sha256="a" * 64,
        folder_name="F",
        mapping_name="m_lineage",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _p("ID", "OUTPUT", dt="integer"),
                    _p("STATUS", "OUTPUT"),
                    _p("TIER", "OUTPUT", dt="integer"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("STATUS", "INPUT/OUTPUT"),
                    _p("TIER", "INPUT/OUTPUT", dt="integer"),
                ],
            ),
            NodeIR(
                instance_name="FIL",
                transformation_name="FIL",
                node_type="Filter",
                attributes={"Filter Condition": "STATUS IN ('A', 'B') AND TIER = 1"},
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("STATUS", "INPUT/OUTPUT"),
                    _p("TIER", "INPUT/OUTPUT", dt="integer"),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("STATUS", "INPUT"),
                    _p("TIER", "INPUT/OUTPUT", dt="integer"),
                    _p("PASS_STATUS", "OUTPUT", expression="STATUS"),
                    _p("MUTATED_STATUS", "OUTPUT", expression="LOWER(STATUS)"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _p("ID", "INPUT", dt="integer", key_type="PRIMARY KEY", nullable="NOTNULL"),
                    _p("RENAMED_STATUS", "INPUT", nullable="NOTNULL"),
                    _p("MUTATED_STATUS", "INPUT"),
                    _p("TIER_AS_STR", "INPUT", dt="string"),
                    _p("TIER_NUM", "INPUT", dt="integer"),
                ],
            ),
        ],
        connectors=[
            _c("SRC", "ID", "SQ", "ID"),
            _c("SRC", "STATUS", "SQ", "STATUS"),
            _c("SRC", "TIER", "SQ", "TIER"),
            _c("SQ", "ID", "FIL", "ID"),
            _c("SQ", "STATUS", "FIL", "STATUS"),
            _c("SQ", "TIER", "FIL", "TIER"),
            _c("FIL", "ID", "EXP", "ID"),
            _c("FIL", "STATUS", "EXP", "STATUS"),
            _c("FIL", "TIER", "EXP", "TIER"),
            _c("EXP", "ID", "TGT", "ID"),
            _c("EXP", "PASS_STATUS", "TGT", "RENAMED_STATUS"),
            _c("EXP", "MUTATED_STATUS", "TGT", "MUTATED_STATUS"),
            _c("EXP", "TIER", "TGT", "TIER_AS_STR"),
            _c("EXP", "TIER", "TGT", "TIER_NUM"),
        ],
    )
    tgt = next(n for n in mapping.nodes if n.instance_name == "TGT")
    av = extract_target_accepted_values(mapping, tgt, target_dialect="duckdb")
    assert av == {
        "RENAMED_STATUS": {"accepted_values": {"arguments": {"values": ["A", "B"]}}},
        "TIER_NUM": {"accepted_values": {"arguments": {"values": [1], "quote": False}}},
    }


def test_lineage_unions_all_constrained_branches_and_drops_if_any_unconstrained() -> None:
    def _build(g2_expr: str) -> MappingIR:
        return MappingIR(
            source_file="uni.xml",
            source_sha256="b" * 64,
            folder_name="F",
            mapping_name="m_uni",
            nodes=[
                NodeIR(
                    instance_name="SRC",
                    transformation_name="SRC",
                    node_type="Source Definition",
                    ports=[_p("STATUS", "OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ",
                    transformation_name="SQ",
                    node_type="Source Qualifier",
                    associated_sources=["SRC"],
                    ports=[_p("STATUS", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="RTR",
                    transformation_name="RTR",
                    node_type="Router",
                    attributes={
                        "group_expression:G1": "STATUS = 'A'",
                        "group_expression:G2": g2_expr,
                    },
                    ports=[
                        _p("STATUS", "INPUT", group_name="INPUT"),
                        _p("STATUS1", "OUTPUT", group_name="G1", ref_field="STATUS"),
                        _p("STATUS2", "OUTPUT", group_name="G2", ref_field="STATUS"),
                    ],
                ),
                NodeIR(
                    instance_name="UNI",
                    transformation_name="UNI",
                    node_type="Union",
                    attributes={"group_type:IN1": "INPUT", "group_type:IN2": "INPUT"},
                    ports=[
                        _p("STATUS_IN1", "INPUT", group_name="IN1", ref_field="STATUS"),
                        _p("STATUS_IN2", "INPUT", group_name="IN2", ref_field="STATUS"),
                        _p("STATUS", "OUTPUT", group_name="OUTPUT"),
                    ],
                ),
                NodeIR(
                    instance_name="TGT",
                    transformation_name="TGT",
                    node_type="Target Definition",
                    ports=[_p("STATUS", "INPUT")],
                ),
            ],
            connectors=[
                _c("SRC", "STATUS", "SQ", "STATUS"),
                _c("SQ", "STATUS", "RTR", "STATUS"),
                _c("RTR", "STATUS1", "UNI", "STATUS_IN1"),
                _c("RTR", "STATUS2", "UNI", "STATUS_IN2"),
                _c("UNI", "STATUS", "TGT", "STATUS"),
            ],
        )

    m_both = _build("STATUS = 'B'")
    tgt_both = next(n for n in m_both.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_both, tgt_both, target_dialect="duckdb") == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["A", "B"]}}}
    }

    m_partial = _build("STATUS != 'Z'")
    tgt_partial = next(n for n in m_partial.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_partial, tgt_partial, target_dialect="duckdb") == {}


def test_lineage_blocks_nullable_outer_join_with_downstream_default() -> None:
    mapping = MappingIR(
        source_file="jnr.xml",
        source_sha256="c" * 64,
        folder_name="F",
        mapping_name="m_jnr_def",
        nodes=[
            NodeIR(
                instance_name="SRC_M",
                transformation_name="SRC_M",
                node_type="Source Definition",
                ports=[_p("ID", "OUTPUT", dt="integer"), _p("STATUS", "OUTPUT")],
            ),
            NodeIR(
                instance_name="SRC_D",
                transformation_name="SRC_D",
                node_type="Source Definition",
                ports=[_p("ID", "OUTPUT", dt="integer")],
            ),
            NodeIR(
                instance_name="SQ_M",
                transformation_name="SQ_M",
                node_type="Source Qualifier",
                associated_sources=["SRC_M"],
                ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("STATUS", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="FIL_M",
                transformation_name="FIL_M",
                node_type="Filter",
                attributes={"Filter Condition": "STATUS = 'A'"},
                ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("STATUS", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ_D",
                transformation_name="SQ_D",
                node_type="Source Qualifier",
                associated_sources=["SRC_D"],
                ports=[_p("ID", "INPUT/OUTPUT", dt="integer")],
            ),
            NodeIR(
                instance_name="JNR",
                transformation_name="JNR",
                node_type="Joiner",
                attributes={"Join Type": "Master Outer Join", "Join Condition": "M_ID = D_ID"},
                ports=[
                    _p("M_ID", "INPUT/OUTPUT", dt="integer", raw_port_type="INPUT/OUTPUT/MASTER"),
                    _p("M_STATUS", "INPUT/OUTPUT", raw_port_type="INPUT/OUTPUT/MASTER"),
                    _p("D_ID", "INPUT/OUTPUT", dt="integer"),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _p("M_STATUS", "INPUT/OUTPUT", default_value="'UNKNOWN'"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[_p("STATUS", "INPUT")],
            ),
        ],
        connectors=[
            _c("SRC_M", "ID", "SQ_M", "ID"),
            _c("SRC_M", "STATUS", "SQ_M", "STATUS"),
            _c("SQ_M", "ID", "FIL_M", "ID"),
            _c("SQ_M", "STATUS", "FIL_M", "STATUS"),
            _c("SRC_D", "ID", "SQ_D", "ID"),
            _c("FIL_M", "ID", "JNR", "M_ID"),
            _c("FIL_M", "STATUS", "JNR", "M_STATUS"),
            _c("SQ_D", "ID", "JNR", "D_ID"),
            _c("JNR", "M_STATUS", "EXP", "M_STATUS"),
            _c("EXP", "M_STATUS", "TGT", "STATUS"),
        ],
    )
    tgt = next(n for n in mapping.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(mapping, tgt, target_dialect="duckdb") == {}


def test_consecutive_filters_intersect_and_contradictory_filters_emit_nothing() -> None:
    def _build(cond2: str) -> MappingIR:
        return MappingIR(
            source_file="f2.xml",
            source_sha256="d" * 64,
            folder_name="F",
            mapping_name="m_f2",
            nodes=[
                NodeIR(
                    instance_name="SRC",
                    transformation_name="SRC",
                    node_type="Source Definition",
                    ports=[_p("STATUS", "OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ",
                    transformation_name="SQ",
                    node_type="Source Qualifier",
                    associated_sources=["SRC"],
                    ports=[_p("STATUS", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="FIL1",
                    transformation_name="FIL1",
                    node_type="Filter",
                    attributes={"Filter Condition": "STATUS IN ('A', 'B', 'C')"},
                    ports=[_p("STATUS", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="FIL2",
                    transformation_name="FIL2",
                    node_type="Filter",
                    attributes={"Filter Condition": cond2},
                    ports=[_p("STATUS", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="TGT",
                    transformation_name="TGT",
                    node_type="Target Definition",
                    ports=[_p("STATUS", "INPUT")],
                ),
            ],
            connectors=[
                _c("SRC", "STATUS", "SQ", "STATUS"),
                _c("SQ", "STATUS", "FIL1", "STATUS"),
                _c("FIL1", "STATUS", "FIL2", "STATUS"),
                _c("FIL2", "STATUS", "TGT", "STATUS"),
            ],
        )

    m_overlap = _build("STATUS IN ('B', 'C', 'D')")
    tgt1 = next(n for n in m_overlap.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_overlap, tgt1, target_dialect="duckdb") == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["B", "C"]}}}
    }

    m_contra = _build("STATUS = 'Z'")
    tgt2 = next(n for n in m_contra.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_contra, tgt2, target_dialect="duckdb") == {}


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_routed_router_default1_and_accepted_values_e2e_validate_and_dbt_build(
    dialect: str, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    dbt_dir, ir_dir, _ = _convert_xml_e2e(
        _routed_router_xml(),
        tmp_path,
        filename="wf_route_orders.xml",
        target_dialect=dialect,
    )

    test_path = dbt_dir / "tests/sales/assert_tgt_reject_orders__router_default1_empty.sql"
    assert test_path.is_file()
    test_sql = test_path.read_text(encoding="utf-8")
    assert "ref('tgt_reject_orders')" in test_sql
    assert "router_default1" in test_sql

    reject_sql = (dbt_dir / "models/marts/sales/tgt_reject_orders.sql").read_text(encoding="utf-8")
    if dialect == "oracle":
        assert "coalesce(" not in reject_sql.lower()
        assert "false" not in reject_sql.lower()
        assert "case when (" in reject_sql.lower()
    else:
        assert "not (coalesce(" in reject_sql.lower()

    models_yml = yaml.safe_load(
        (dbt_dir / "models/marts/sales/_sales__models.yml").read_text(encoding="utf-8")
    )
    by_name = {m["name"]: m for m in models_yml["models"]}

    active_cols = {c["name"]: c for c in by_name["tgt_active_orders"]["columns"]}
    assert active_cols["order_id"]["data_tests"] == ["not_null", "unique"]
    assert active_cols["order_status"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["OPEN", "PENDING"]}}},
    ]
    assert active_cols["tier_cd"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": [1, 2], "quote": False}}}
    ]

    reject_cols = {c["name"]: c for c in by_name["tgt_reject_orders"]["columns"]}
    assert reject_cols["order_id"]["data_tests"] == ["not_null", "unique"]
    assert "data_tests" not in reject_cols["order_status"]
    assert "data_tests" not in reject_cols["tier_cd"]

    from inf2dbt.ingest.splitter import load_ir_directory

    mappings, _ = load_ir_directory(ir_dir)
    static_rep = validate_project_directory(
        dbt_dir, mappings=mappings, target_dialect=dialect, schema_freeze=True
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]

    if dialect != "duckdb":
        return

    runs: _DuckdbRuns = request.getfixturevalue("duckdb_runs")
    assert_project_contains(dbt_dir, runs.dbt_dir)

    assert runs.compile_rep.passed, [d.message for d in runs.compile_rep.diagnostics]

    res_clean = runs.clean
    assert res_clean.returncode == 0, f"{res_clean.stdout}\n{res_clean.stderr}"
    assert "MissingArgumentsPropertyInGenericTestDeprecation" not in res_clean.stdout
    assert "assert_tgt_reject_orders__router_default1_empty" in res_clean.stdout
    assert "accepted_values_tgt_active_orders_order_status" in res_clean.stdout
    assert "accepted_values_tgt_active_orders_tier_cd" in res_clean.stdout

    res_rej = runs.bad
    assert res_rej.returncode != 0
    assert "FAIL 1 assert_tgt_reject_orders__router_default1_empty" in res_rej.stdout

    res_bad_val = runs.corrupt
    assert res_bad_val.returncode != 0
    assert "accepted_values_tgt_active_orders_order_status" in res_bad_val.stdout


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_unrouted_router_default1_singular_test_e2e_and_dbt_build(
    dialect: str, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    dbt_dir, ir_dir, _ = _convert_xml_e2e(
        _unrouted_router_xml(),
        tmp_path,
        filename="wf_split_events.xml",
        target_dialect=dialect,
    )

    test_path = (
        dbt_dir
        / "tests/billing/assert_billing__m_split_events__rtr_rec_type__router_default1_empty.sql"
    )
    assert test_path.is_file()
    test_sql = test_path.read_text(encoding="utf-8")
    assert "int_split_events__enriched" in test_sql
    assert "rtr_rec_type__default1" in test_sql
    if dialect == "oracle":
        assert "false" not in test_sql.lower()
        assert "case when (" in test_sql.lower()
    else:
        assert "not (coalesce(" in test_sql.lower()

    models_yml = yaml.safe_load(
        (dbt_dir / "models/marts/billing/_billing__models.yml").read_text(encoding="utf-8")
    )
    by_name = {m["name"]: m for m in models_yml["models"]}
    hdr_cols = {c["name"]: c for c in by_name["tgt_headers"]["columns"]}
    dtl_cols = {c["name"]: c for c in by_name["tgt_details"]["columns"]}
    assert hdr_cols["rec_type"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["H"]}}},
    ]
    assert dtl_cols["rec_type"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["D", "T"]}}},
    ]

    from inf2dbt.ingest.splitter import load_ir_directory

    mappings, _ = load_ir_directory(ir_dir)
    static_rep = validate_project_directory(
        dbt_dir, mappings=mappings, target_dialect=dialect, schema_freeze=True
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]

    if dialect != "duckdb":
        return

    runs: _DuckdbRuns = request.getfixturevalue("duckdb_runs")
    assert_project_contains(dbt_dir, runs.dbt_dir)

    assert runs.compile_rep.passed, [d.message for d in runs.compile_rep.diagnostics]

    res_ok = runs.clean
    assert res_ok.returncode == 0, f"{res_ok.stdout}\n{res_ok.stderr}"
    assert "assert_billing__m_split_events__rtr_rec_type__router_default1_empty" in res_ok.stdout

    res_bad = runs.bad
    assert res_bad.returncode != 0
    assert (
        "FAIL 2 assert_billing__m_split_events__rtr_rec_type__router_default1_empty"
        in res_bad.stdout
    )


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_filter_accepted_values_preserves_composite_pk_and_dbt_build(
    dialect: str, tmp_path: Path
) -> None:
    dbt_dir, ir_dir, _ = _convert_xml_e2e(
        _filter_composite_pk_xml(),
        tmp_path,
        filename="wf_filter_ledger.xml",
        target_dialect=dialect,
    )

    models_yml = yaml.safe_load(
        (dbt_dir / "models/marts/finance/_finance__models.yml").read_text(encoding="utf-8")
    )
    model = next(m for m in models_yml["models"] if m["name"] == "fct_ledger_filtered")
    assert model["config"]["contract"]["enforced"] is True
    assert model["data_tests"] == [
        {
            "dbt_utils.unique_combination_of_columns": {
                "combination_of_columns": ["acct_id", "currency_cd"]
            }
        }
    ]
    cols = {c["name"]: c for c in model["columns"]}
    assert cols["acct_id"]["data_tests"] == ["not_null"]
    assert cols["currency_cd"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["EUR", "USD"]}}},
    ]
    assert cols["rec_type"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["*D"]}}},
    ]
    assert cols["book_no"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": [10, 20], "quote": False}}}
    ]

    from inf2dbt.ingest.splitter import load_ir_directory

    mappings, _ = load_ir_directory(ir_dir)
    static_rep = validate_project_directory(
        dbt_dir, mappings=mappings, target_dialect=dialect, schema_freeze=True
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]

    if dialect != "duckdb":
        return

    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]

    db_path = tmp_path / "ledger.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA fin; CREATE SCHEMA dbt_target;")
    con.execute(
        "CREATE TABLE fin.LEDGER_SRC AS SELECT * FROM (VALUES "
        "(1, 'USD', '*D', 10), "
        "(2, 'EUR', '*D', 20), "
        "(3, 'GBP', '*D', 10), "
        "(4, 'USD', '*H', 10)) t(acct_id, currency_cd, rec_type, book_no)"
    )
    con.close()
    res = _run_dbt_cmd(dbt_dir, db_path, tmp_path / "prof_fin", ["build"], deps=False)
    assert res.returncode == 0, f"{res.stdout}\n{res.stderr}"
    assert "test `accepted_values`" not in res.stdout
    assert "accepted_values_fct_ledger_filtered_currency_cd__EUR__USD" in res.stdout
    assert "accepted_values_fct_ledger_filtered_book_no__False__10__20" in res.stdout


def test_single_target_unrouted_router_default1_and_ungrouped_agg_fallback() -> None:
    m_single = MappingIR(
        source_file="single.xml",
        source_sha256="e" * 64,
        folder_name="CORE",
        mapping_name="m_single_rtr",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[_p("REGION", "OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[_p("REGION", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="RTR_REG",
                transformation_name="RTR_REG",
                node_type="Router",
                attributes={"group_expression:VALID": "REGION IN ('US', 'EU')"},
                ports=[
                    _p("REGION", "INPUT", group_name="INPUT"),
                    _p("REGION1", "OUTPUT", group_name="VALID", ref_field="REGION"),
                ],
            ),
            NodeIR(
                instance_name="TGT_VALID",
                transformation_name="TGT_VALID",
                node_type="Target Definition",
                ports=[_p("REGION", "INPUT", nullable="NOTNULL")],
            ),
        ],
        connectors=[
            _c("SRC", "REGION", "SQ", "REGION"),
            _c("SQ", "REGION", "RTR_REG", "REGION"),
            _c("RTR_REG", "REGION1", "TGT_VALID", "REGION"),
        ],
    )
    prop = plan_workflow_hierarchy(None, [m_single], {}, workflow_name_fallback="wf_single")
    res = DeterministicConversionEngine().convert(m_single, prop, "duckdb", ProjectConfig())
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    singular = [f for f in res.files if f.file_kind == "singular_test"]
    assert len(singular) == 1
    assert singular[0].relative_path == Path(
        "tests/core/assert_core__m_single_rtr__rtr_reg__router_default1_empty.sql"
    )
    assert "rtr_reg__default1" in singular[0].content
    report = validate_emitted_files(res.files, target_dialect="duckdb", mappings=[m_single])
    assert report.passed, [d.message for d in report.diagnostics]

    m_agg = MappingIR(
        source_file="agg.xml",
        source_sha256="f" * 64,
        folder_name="CORE",
        mapping_name="m_rtr_agg_reject",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[_p("STATUS", "OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[_p("STATUS", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="RTR",
                transformation_name="RTR",
                node_type="Router",
                attributes={"group_expression:OK": "STATUS = 'OK'"},
                ports=[
                    _p("STATUS", "INPUT", group_name="INPUT"),
                    _p("STATUS1", "OUTPUT", group_name="OK", ref_field="STATUS"),
                    _p("STATUS2", "OUTPUT", group_name="DEFAULT1", ref_field="STATUS"),
                ],
            ),
            NodeIR(
                instance_name="AGG_CNT",
                transformation_name="AGG_CNT",
                node_type="Aggregator",
                ports=[
                    _p("STATUS", "INPUT"),
                    _p("REJ_CNT", "OUTPUT", dt="bigint", expression="COUNT(STATUS)"),
                ],
            ),
            NodeIR(
                instance_name="TGT_OK",
                transformation_name="TGT_OK",
                node_type="Target Definition",
                ports=[_p("STATUS", "INPUT")],
            ),
            NodeIR(
                instance_name="TGT_REJ_SUMMARY",
                transformation_name="TGT_REJ_SUMMARY",
                node_type="Target Definition",
                ports=[_p("REJ_CNT", "INPUT", dt="bigint")],
            ),
        ],
        connectors=[
            _c("SRC", "STATUS", "SQ", "STATUS"),
            _c("SQ", "STATUS", "RTR", "STATUS"),
            _c("RTR", "STATUS1", "TGT_OK", "STATUS"),
            _c("RTR", "STATUS2", "AGG_CNT", "STATUS"),
            _c("AGG_CNT", "REJ_CNT", "TGT_REJ_SUMMARY", "REJ_CNT"),
        ],
    )
    prop_agg = plan_workflow_hierarchy(None, [m_agg], {}, workflow_name_fallback="wf_agg")
    res_agg = DeterministicConversionEngine().convert(m_agg, prop_agg, "duckdb", ProjectConfig())
    assert res_agg.status == "CONVERTED", [d.message for d in res_agg.diagnostics]
    singular_agg = [f for f in res_agg.files if f.file_kind == "singular_test"]
    assert len(singular_agg) == 1
    assert "tgt_rej_summary" not in singular_agg[0].relative_path.name
    assert "rtr__default1" in singular_agg[0].content


def test_blocked_unrouted_router_skips_broken_singular_test_and_multiwave_merges(
    tmp_path: Path,
) -> None:
    m_blocked = MappingIR(
        source_file="blk.xml",
        source_sha256="1" * 64,
        folder_name="F",
        mapping_name="m_blk",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[_p("STATUS", "OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                attributes={"Sql Query": "SELECT * FROM SRC"},
                ports=[_p("STATUS", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="RTR",
                transformation_name="RTR",
                node_type="Router",
                attributes={"group_expression:OK": "STATUS = 'OK'"},
                ports=[
                    _p("STATUS", "INPUT", group_name="INPUT"),
                    _p("STATUS1", "OUTPUT", group_name="OK", ref_field="STATUS"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[_p("STATUS", "INPUT")],
            ),
        ],
        connectors=[
            _c("SRC", "STATUS", "SQ", "STATUS"),
            _c("SQ", "STATUS", "RTR", "STATUS"),
            _c("RTR", "STATUS1", "TGT", "STATUS"),
        ],
    )
    prop = plan_workflow_hierarchy(None, [m_blocked], {}, workflow_name_fallback="wf_blk")
    res = DeterministicConversionEngine().convert(m_blocked, prop, "duckdb", ProjectConfig())
    assert res.status == "PARTIAL"
    assert [f for f in res.files if f.file_kind == "singular_test"] == []

    m_clean = m_blocked.model_copy(
        update={
            "nodes": [
                n.model_copy(update={"attributes": {}}) if n.instance_name == "SQ" else n
                for n in m_blocked.nodes
            ]
        }
    )
    prop_w1 = plan_workflow_hierarchy(None, [m_clean], {}, workflow_name_fallback="wf_wave1")
    prop_w2 = plan_workflow_hierarchy(None, [m_clean], {}, workflow_name_fallback="wf_wave2")
    res_w1 = DeterministicConversionEngine().convert(m_clean, prop_w1, "duckdb", ProjectConfig())
    res_w2 = DeterministicConversionEngine().convert(m_clean, prop_w2, "duckdb", ProjectConfig())

    t1 = next(f for f in res_w1.files if f.file_kind == "singular_test")
    t2 = next(f for f in res_w2.files if f.file_kind == "singular_test")
    write_emitted_files(tmp_path, [t1])
    merged, diags = merge_with_existing_project_files(tmp_path, {t2.relative_path: t2})
    assert diags == []
    merged_content = merged[t2.relative_path].content
    assert "wf_wave1" in merged_content
    assert "wf_wave2" in merged_content
    assert "router_default1" in merged_content
