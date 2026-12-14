from __future__ import annotations

import io
import json
import os
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.legacy_tests import (
    ClosedExprConstraint,
    LiteralConstraint,
    extract_closed_expr_constraint,
    extract_target_accepted_values,
)
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.validate.dbt_validator import (
    find_dbt_executable,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.static_validator import validate_project_directory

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


def _run_dbt_cmd(
    dbt_dir: Path,
    duckdb_path: Path,
    profiles_dir: Path,
    subcmd: list[str],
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
    return subprocess.run(
        [dbt_exe, *subcmd, "--project-dir", str(dbt_dir), "--profiles-dir", str(profiles_dir)],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )


def test_extract_closed_expr_constraint_cases_and_decodes() -> None:
    assert extract_closed_expr_constraint(
        "CASE WHEN AMT > 100 THEN 'HIGH' WHEN AMT > 10 THEN 'MED' ELSE 'LOW' END"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("HIGH", "LOW", "MED")), False)

    assert extract_closed_expr_constraint(
        "CASE STATUS WHEN 'A' THEN 'ACTIVE' WHEN 'I' THEN 'INACTIVE' END"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("ACTIVE", "INACTIVE")), True)

    assert extract_closed_expr_constraint(
        "CASE WHEN FLAG = 1 THEN 'Y' WHEN FLAG = 0 THEN 'N' ELSE NULL END"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("N", "Y")), True)

    assert extract_closed_expr_constraint(
        "DECODE(STATUS, 'A', 'ACTIVE', 'I', 'INACTIVE', 'OTHER')"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("ACTIVE", "INACTIVE", "OTHER")), False)

    assert extract_closed_expr_constraint(
        "DECODE(STATUS, 'A', 'ACTIVE', 'I', 'INACTIVE')"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("ACTIVE", "INACTIVE")), True)

    assert extract_closed_expr_constraint(
        "DECODE(TRUE, AMT > 100, 1, AMT > 0, 0, -1)"
    ) == ClosedExprConstraint(LiteralConstraint("numeric", (-1, 0, 1)), False)

    assert extract_closed_expr_constraint(
        "CASE WHEN A = 1 THEN 'X' ELSE CASE WHEN B = 1 THEN 'Y' ELSE 'Z' END END"
    ) == ClosedExprConstraint(LiteralConstraint("string", ("X", "Y", "Z")), False)


@pytest.mark.parametrize(
    ("expr", "dialect"),
    [
        ("CASE WHEN AMT > 0 THEN 'Y' ELSE OTHER_COL END", "duckdb"),
        ("DECODE(STATUS, 'A', 'ACTIVE', STATUS)", "duckdb"),
        ("DECODE(STATUS, 'A', 'ACTIVE', UPPER('other'))", "duckdb"),
        ("CASE WHEN AMT > 0 THEN 'Y' ELSE $$DEFAULT_FLAG END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN 'Y' ELSE 1 END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN TRUE ELSE FALSE END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN 1.5 ELSE 2.5 END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN NULL ELSE NULL END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN 'O''Brien' ELSE 'Smith' END", "duckdb"),
        ("CASE WHEN AMT > 0 THEN 'Y' ELSE '' END", "oracle"),
        ("UPPER(CASE WHEN AMT > 0 THEN 'Y' ELSE 'N' END)", "duckdb"),
        ("NVL(STATUS, 'UNKNOWN')", "duckdb"),
        ("'CONSTANT_ONLY'", "duckdb"),
        ("DECODE(STATUS, 'A', 'Y', :LKP.LKP_FLAG(ID))", "duckdb"),
    ],
)
def test_extract_closed_expr_constraint_bails_out_on_unsafe_or_non_closed(
    expr: str, dialect: str
) -> None:
    assert extract_closed_expr_constraint(expr, target_dialect=dialect) is None


def test_closed_decode_case_lineage_var_passthrough_agg_and_filter_intersection() -> None:
    mapping = MappingIR(
        source_file="closed.xml",
        source_sha256="a" * 64,
        folder_name="SALES",
        mapping_name="m_closed_exprs",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _p("ID", "OUTPUT", dt="integer"),
                    _p("AMT", "OUTPUT", dt="integer"),
                    _p("RAW_CODE", "OUTPUT"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("AMT", "INPUT/OUTPUT", dt="integer"),
                    _p("RAW_CODE", "INPUT/OUTPUT"),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("AMT", "INPUT/OUTPUT", dt="integer"),
                    _p("RAW_CODE", "INPUT"),
                    _p(
                        "v_seg",
                        "LOCAL VARIABLE",
                        expression="DECODE(TRUE, AMT >= 1000, 'VIP', AMT >= 100, 'STD', 'LOW')",
                    ),
                    _p("O_SEG", "OUTPUT", expression="v_seg"),
                    _p(
                        "O_FLAG",
                        "OUTPUT",
                        expression=(
                            "CASE WHEN RAW_CODE = 'A' THEN 'Y' "
                            "WHEN RAW_CODE = 'I' THEN 'N' END"
                        ),
                    ),
                    _p(
                        "O_OPEN_CASE",
                        "OUTPUT",
                        expression="CASE WHEN RAW_CODE = 'A' THEN 'Y' ELSE RAW_CODE END",
                    ),
                    _p(
                        "O_TIER",
                        "OUTPUT",
                        dt="integer",
                        expression="DECODE(RAW_CODE, 'A', 1, 'B', 2, 3)",
                    ),
                    _p("O_MUTATED", "OUTPUT", expression="LOWER(O_SEG)"),
                ],
            ),
            NodeIR(
                instance_name="FIL",
                transformation_name="FIL",
                node_type="Filter",
                attributes={"Filter Condition": "O_SEG IN ('VIP', 'STD')"},
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer"),
                    _p("AMT", "INPUT/OUTPUT", dt="integer"),
                    _p("O_SEG", "INPUT/OUTPUT"),
                    _p("O_FLAG", "INPUT/OUTPUT"),
                    _p("O_OPEN_CASE", "INPUT/OUTPUT"),
                    _p("O_TIER", "INPUT/OUTPUT", dt="integer"),
                    _p("O_MUTATED", "INPUT/OUTPUT"),
                ],
            ),
            NodeIR(
                instance_name="AGG",
                transformation_name="AGG",
                node_type="Aggregator",
                ports=[
                    _p("ID", "INPUT/OUTPUT", dt="integer", expression_type="GROUPBY"),
                    _p("AMT", "INPUT", dt="integer"),
                    _p("O_SEG", "INPUT/OUTPUT", expression_type="GROUPBY"),
                    _p("O_FLAG", "INPUT/OUTPUT", expression_type="GROUPBY"),
                    _p("O_OPEN_CASE", "INPUT/OUTPUT", expression_type="GROUPBY"),
                    _p("O_TIER", "INPUT/OUTPUT", dt="integer", expression_type="GROUPBY"),
                    _p("O_MUTATED", "INPUT/OUTPUT", expression_type="GROUPBY"),
                    _p(
                        "AGG_BUCKET",
                        "OUTPUT",
                        expression="CASE WHEN SUM(AMT) > 500 THEN 'BIG' ELSE 'SMALL' END",
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _p("ID", "INPUT", dt="integer"),
                    _p("SEG", "INPUT"),
                    _p("FLAG", "INPUT"),
                    _p("OPEN_CASE", "INPUT"),
                    _p("TIER", "INPUT", dt="integer"),
                    _p("TIER_STR", "INPUT", dt="string"),
                    _p("MUTATED", "INPUT"),
                    _p("AGG_BUCKET", "INPUT"),
                ],
            ),
        ],
        connectors=[
            _c("SRC", "ID", "SQ", "ID"),
            _c("SRC", "AMT", "SQ", "AMT"),
            _c("SRC", "RAW_CODE", "SQ", "RAW_CODE"),
            _c("SQ", "ID", "EXP", "ID"),
            _c("SQ", "AMT", "EXP", "AMT"),
            _c("SQ", "RAW_CODE", "EXP", "RAW_CODE"),
            _c("EXP", "ID", "FIL", "ID"),
            _c("EXP", "AMT", "FIL", "AMT"),
            _c("EXP", "O_SEG", "FIL", "O_SEG"),
            _c("EXP", "O_FLAG", "FIL", "O_FLAG"),
            _c("EXP", "O_OPEN_CASE", "FIL", "O_OPEN_CASE"),
            _c("EXP", "O_TIER", "FIL", "O_TIER"),
            _c("EXP", "O_MUTATED", "FIL", "O_MUTATED"),
            _c("FIL", "ID", "AGG", "ID"),
            _c("FIL", "AMT", "AGG", "AMT"),
            _c("FIL", "O_SEG", "AGG", "O_SEG"),
            _c("FIL", "O_FLAG", "AGG", "O_FLAG"),
            _c("FIL", "O_OPEN_CASE", "AGG", "O_OPEN_CASE"),
            _c("FIL", "O_TIER", "AGG", "O_TIER"),
            _c("FIL", "O_MUTATED", "AGG", "O_MUTATED"),
            _c("AGG", "ID", "TGT", "ID"),
            _c("AGG", "O_SEG", "TGT", "SEG"),
            _c("AGG", "O_FLAG", "TGT", "FLAG"),
            _c("AGG", "O_OPEN_CASE", "TGT", "OPEN_CASE"),
            _c("AGG", "O_TIER", "TGT", "TIER"),
            _c("AGG", "O_TIER", "TGT", "TIER_STR"),
            _c("AGG", "O_MUTATED", "TGT", "MUTATED"),
            _c("AGG", "AGG_BUCKET", "TGT", "AGG_BUCKET"),
        ],
    )
    tgt = next(n for n in mapping.nodes if n.instance_name == "TGT")
    full = extract_target_accepted_values(mapping, tgt, target_dialect="duckdb")
    assert full == {
        "SEG": {"accepted_values": {"arguments": {"values": ["STD", "VIP"]}}},
        "FLAG": {"accepted_values": {"arguments": {"values": ["N", "Y"]}}},
        "TIER": {"accepted_values": {"arguments": {"values": [1, 2, 3], "quote": False}}},
        "AGG_BUCKET": {"accepted_values": {"arguments": {"values": ["BIG", "SMALL"]}}},
    }

    inc = extract_target_accepted_values(
        mapping, tgt, target_dialect="duckdb", is_incremental=True
    )
    assert inc == {
        "SEG": {
            "accepted_values": {
                "arguments": {"values": ["STD", "VIP"]},
                "config": {"severity": "warn"},
            }
        },
        "FLAG": {
            "accepted_values": {
                "arguments": {"values": ["N", "Y"]},
                "config": {"severity": "warn"},
            }
        },
        "TIER": {
            "accepted_values": {
                "arguments": {"values": [1, 2, 3], "quote": False},
                "config": {"severity": "warn"},
            }
        },
        "AGG_BUCKET": {
            "accepted_values": {
                "arguments": {"values": ["BIG", "SMALL"]},
                "config": {"severity": "warn"},
            }
        },
    }


def test_bailout_outer_join_nullable_side_without_default_and_sql_override() -> None:
    def _join_mapping(join_type: str) -> MappingIR:
        return MappingIR(
            source_file="jnr.xml",
            source_sha256="b" * 64,
            folder_name="F",
            mapping_name="m_jnr",
            nodes=[
                NodeIR(
                    instance_name="SRC_M",
                    transformation_name="SRC_M",
                    node_type="Source Definition",
                    ports=[_p("ID", "OUTPUT", dt="integer"), _p("M_STAT", "OUTPUT")],
                ),
                NodeIR(
                    instance_name="SRC_D",
                    transformation_name="SRC_D",
                    node_type="Source Definition",
                    ports=[_p("ID", "OUTPUT", dt="integer"), _p("D_STAT", "OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ_M",
                    transformation_name="SQ_M",
                    node_type="Source Qualifier",
                    associated_sources=["SRC_M"],
                    ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("M_STAT", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="SQ_D",
                    transformation_name="SQ_D",
                    node_type="Source Qualifier",
                    associated_sources=["SRC_D"],
                    ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("D_STAT", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="FIL_M",
                    transformation_name="FIL_M",
                    node_type="Filter",
                    attributes={"Filter Condition": "M_STAT IN ('A', 'B')"},
                    ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("M_STAT", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="FIL_D",
                    transformation_name="FIL_D",
                    node_type="Filter",
                    attributes={"Filter Condition": "D_STAT IN ('X', 'Y')"},
                    ports=[_p("ID", "INPUT/OUTPUT", dt="integer"), _p("D_STAT", "INPUT/OUTPUT")],
                ),
                NodeIR(
                    instance_name="JNR",
                    transformation_name="JNR",
                    node_type="Joiner",
                    attributes={"Join Type": join_type, "Join Condition": "M_ID = D_ID"},
                    ports=[
                        _p(
                            "M_ID",
                            "INPUT/OUTPUT",
                            dt="integer",
                            raw_port_type="INPUT/OUTPUT/MASTER",
                        ),
                        _p("M_STAT", "INPUT/OUTPUT", raw_port_type="INPUT/OUTPUT/MASTER"),
                        _p("D_ID", "INPUT/OUTPUT", dt="integer"),
                        _p("D_STAT", "INPUT/OUTPUT"),
                    ],
                ),
                NodeIR(
                    instance_name="TGT",
                    transformation_name="TGT",
                    node_type="Target Definition",
                    ports=[_p("M_STAT", "INPUT"), _p("D_STAT", "INPUT")],
                ),
            ],
            connectors=[
                _c("SRC_M", "ID", "SQ_M", "ID"),
                _c("SRC_M", "M_STAT", "SQ_M", "M_STAT"),
                _c("SRC_D", "ID", "SQ_D", "ID"),
                _c("SRC_D", "D_STAT", "SQ_D", "D_STAT"),
                _c("SQ_M", "ID", "FIL_M", "ID"),
                _c("SQ_M", "M_STAT", "FIL_M", "M_STAT"),
                _c("SQ_D", "ID", "FIL_D", "ID"),
                _c("SQ_D", "D_STAT", "FIL_D", "D_STAT"),
                _c("FIL_M", "ID", "JNR", "M_ID"),
                _c("FIL_M", "M_STAT", "JNR", "M_STAT"),
                _c("FIL_D", "ID", "JNR", "D_ID"),
                _c("FIL_D", "D_STAT", "JNR", "D_STAT"),
                _c("JNR", "M_STAT", "TGT", "M_STAT"),
                _c("JNR", "D_STAT", "TGT", "D_STAT"),
            ],
        )

    m_normal = _join_mapping("Normal Join")
    t_normal = next(n for n in m_normal.nodes if n.instance_name == "TGT")
    assert set(extract_target_accepted_values(m_normal, t_normal, target_dialect="duckdb")) == {
        "M_STAT",
        "D_STAT",
    }

    m_master_outer = _join_mapping("Master Outer Join")
    t_mo = next(n for n in m_master_outer.nodes if n.instance_name == "TGT")
    assert set(extract_target_accepted_values(m_master_outer, t_mo, target_dialect="duckdb")) == {
        "D_STAT"
    }

    m_detail_outer = _join_mapping("Detail Outer Join")
    t_do = next(n for n in m_detail_outer.nodes if n.instance_name == "TGT")
    assert set(extract_target_accepted_values(m_detail_outer, t_do, target_dialect="duckdb")) == {
        "M_STAT"
    }

    m_full = _join_mapping("Full Outer Join")
    t_full = next(n for n in m_full.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_full, t_full, target_dialect="duckdb") == {}

    m_sql_ov = MappingIR(
        source_file="sq_ov.xml",
        source_sha256="c" * 64,
        folder_name="F",
        mapping_name="m_sq_ov",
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
                attributes={
                    "Sql Query": (
                        "SELECT CASE WHEN STATUS = 'A' THEN 'Y' ELSE 'N' END AS STATUS "
                        "FROM SRC WHERE STATUS IN ('A', 'B')"
                    )
                },
                ports=[_p("STATUS", "INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[_p("STATUS", "INPUT")],
            ),
        ],
        connectors=[_c("SRC", "STATUS", "SQ", "STATUS"), _c("SQ", "STATUS", "TGT", "STATUS")],
    )
    t_ov = next(n for n in m_sql_ov.nodes if n.instance_name == "TGT")
    assert extract_target_accepted_values(m_sql_ov, t_ov, target_dialect="duckdb") == {}


def _closed_decode_xml(*, incremental: bool) -> str:
    if incremental:
        sess_tgt_attrs = (
            '<ATTRIBUTE NAME="Truncate target table option" VALUE="NO"/>'
            '<ATTRIBUTE NAME="Update else Insert" VALUE="YES"/>'
        )
        wf_name = "wf_inc_segments"
        map_name = "m_inc_segments"
        tgt_name = "TGT_SEGMENTS_INC"
    else:
        sess_tgt_attrs = '<ATTRIBUTE NAME="Truncate target table option" VALUE="YES"/>'
        wf_name = "wf_full_segments"
        map_name = "m_full_segments"
        tgt_name = "TGT_SEGMENTS_FULL"
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART CREATION_DATE="01/01/2025 00:00:00" REPOSITORY_VERSION="188.97">
<REPOSITORY NAME="REPO" VERSION="188" CODEPAGE="UTF-8" DATABASETYPE="Oracle">
<FOLDER NAME="CRM" GROUP="" OWNER="admin" SHARED="NOTSHARED">
  <SOURCE NAME="SRC_ACCTS" DATABASETYPE="Oracle" OWNERNAME="crm">
    <SOURCEFIELD NAME="ACCT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
        NULLABLE="NOTNULL"/>
    <SOURCEFIELD NAME="STATUS" DATATYPE="varchar2" PRECISION="20" SCALE="0"
        NULLABLE="NOTNULL"/>
    <SOURCEFIELD NAME="AMT" DATATYPE="integer" PRECISION="10" SCALE="0"
        NULLABLE="NOTNULL"/>
  </SOURCE>
  <TARGET NAME="{tgt_name}" DATABASETYPE="Oracle">
    <TARGETFIELD NAME="ACCT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
        KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
    <TARGETFIELD NAME="STATUS" DATATYPE="varchar2" PRECISION="20" SCALE="0"
        NULLABLE="NOTNULL"/>
    <TARGETFIELD NAME="SEG_LABEL" DATATYPE="varchar2" PRECISION="20" SCALE="0"
        NULLABLE="NOTNULL"/>
    <TARGETFIELD NAME="OPT_FLAG" DATATYPE="varchar2" PRECISION="5" SCALE="0"
        NULLABLE="NULL"/>
    <TARGETFIELD NAME="TIER_NO" DATATYPE="integer" PRECISION="10" SCALE="0"
        NULLABLE="NOTNULL"/>
    <TARGETFIELD NAME="FREE_NOTE" DATATYPE="varchar2" PRECISION="20" SCALE="0"
        NULLABLE="NULL"/>
  </TARGET>
  <MAPPING NAME="{map_name}" ISVALID="YES">
    <TRANSFORMATION NAME="SQ_ACCTS" TYPE="Source Qualifier">
      <TRANSFORMFIELD NAME="ACCT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="STATUS" DATATYPE="string" PRECISION="20" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="AMT" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
    </TRANSFORMATION>
    <TRANSFORMATION NAME="FIL_ACTIVE" TYPE="Filter">
      <TRANSFORMFIELD NAME="ACCT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="STATUS" DATATYPE="string" PRECISION="20" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="AMT" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TABLEATTRIBUTE NAME="Filter Condition" VALUE="STATUS IN ('ACTIVE', 'PENDING')"/>
    </TRANSFORMATION>
    <TRANSFORMATION NAME="EXP_CLASSIFY" TYPE="Expression">
      <TRANSFORMFIELD NAME="ACCT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="STATUS" DATATYPE="string" PRECISION="20" SCALE="0"
          PORTTYPE="INPUT/OUTPUT"/>
      <TRANSFORMFIELD NAME="AMT" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT"/>
      <TRANSFORMFIELD NAME="O_SEG" DATATYPE="string" PRECISION="20" SCALE="0"
          PORTTYPE="OUTPUT"
          EXPRESSION="DECODE(TRUE, AMT &gt;= 1000, 'ENTERPRISE', AMT &gt;= 100, 'SMB', 'STARTER')"/>
      <TRANSFORMFIELD NAME="O_OPT_FLAG" DATATYPE="string" PRECISION="5" SCALE="0"
          PORTTYPE="OUTPUT"
          EXPRESSION="CASE WHEN AMT &gt;= 1000 THEN 'Y' WHEN AMT &gt;= 100 THEN 'N' END"/>
      <TRANSFORMFIELD NAME="O_TIER_NO" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="OUTPUT"
          EXPRESSION="DECODE(STATUS, 'ACTIVE', 1, 'PENDING', 2, 0)"/>
      <TRANSFORMFIELD NAME="O_FREE_NOTE" DATATYPE="string" PRECISION="20" SCALE="0"
          PORTTYPE="OUTPUT"
          EXPRESSION="CASE WHEN AMT &gt;= 1000 THEN 'TOP' ELSE STATUS END"/>
    </TRANSFORMATION>
    <INSTANCE NAME="SRC_ACCTS" TRANSFORMATION_NAME="SRC_ACCTS"
        TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
    <INSTANCE NAME="SQ_ACCTS" TRANSFORMATION_NAME="SQ_ACCTS"
        TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
      <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ACCTS"/>
    </INSTANCE>
    <INSTANCE NAME="FIL_ACTIVE" TRANSFORMATION_NAME="FIL_ACTIVE"
        TRANSFORMATION_TYPE="Filter" TYPE="TRANSFORMATION"/>
    <INSTANCE NAME="EXP_CLASSIFY" TRANSFORMATION_NAME="EXP_CLASSIFY"
        TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
    <INSTANCE NAME="{tgt_name}" TRANSFORMATION_NAME="{tgt_name}"
        TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
    <CONNECTOR FROMINSTANCE="SRC_ACCTS" FROMFIELD="ACCT_ID"
        TOINSTANCE="SQ_ACCTS" TOFIELD="ACCT_ID"/>
    <CONNECTOR FROMINSTANCE="SRC_ACCTS" FROMFIELD="STATUS"
        TOINSTANCE="SQ_ACCTS" TOFIELD="STATUS"/>
    <CONNECTOR FROMINSTANCE="SRC_ACCTS" FROMFIELD="AMT"
        TOINSTANCE="SQ_ACCTS" TOFIELD="AMT"/>
    <CONNECTOR FROMINSTANCE="SQ_ACCTS" FROMFIELD="ACCT_ID"
        TOINSTANCE="FIL_ACTIVE" TOFIELD="ACCT_ID"/>
    <CONNECTOR FROMINSTANCE="SQ_ACCTS" FROMFIELD="STATUS"
        TOINSTANCE="FIL_ACTIVE" TOFIELD="STATUS"/>
    <CONNECTOR FROMINSTANCE="SQ_ACCTS" FROMFIELD="AMT"
        TOINSTANCE="FIL_ACTIVE" TOFIELD="AMT"/>
    <CONNECTOR FROMINSTANCE="FIL_ACTIVE" FROMFIELD="ACCT_ID"
        TOINSTANCE="EXP_CLASSIFY" TOFIELD="ACCT_ID"/>
    <CONNECTOR FROMINSTANCE="FIL_ACTIVE" FROMFIELD="STATUS"
        TOINSTANCE="EXP_CLASSIFY" TOFIELD="STATUS"/>
    <CONNECTOR FROMINSTANCE="FIL_ACTIVE" FROMFIELD="AMT"
        TOINSTANCE="EXP_CLASSIFY" TOFIELD="AMT"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="ACCT_ID"
        TOINSTANCE="{tgt_name}" TOFIELD="ACCT_ID"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="STATUS"
        TOINSTANCE="{tgt_name}" TOFIELD="STATUS"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="O_SEG"
        TOINSTANCE="{tgt_name}" TOFIELD="SEG_LABEL"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="O_OPT_FLAG"
        TOINSTANCE="{tgt_name}" TOFIELD="OPT_FLAG"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="O_TIER_NO"
        TOINSTANCE="{tgt_name}" TOFIELD="TIER_NO"/>
    <CONNECTOR FROMINSTANCE="EXP_CLASSIFY" FROMFIELD="O_FREE_NOTE"
        TOINSTANCE="{tgt_name}" TOFIELD="FREE_NOTE"/>
  </MAPPING>
  <SESSION NAME="s_{map_name}" MAPPINGNAME="{map_name}" ISVALID="YES">
    <SESSTRANSFORMATIONINST SINSTANCENAME="{tgt_name}"
        TRANSFORMATIONNAME="{tgt_name}" TRANSFORMATIONTYPE="Target Definition">
      {sess_tgt_attrs}
    </SESSTRANSFORMATIONINST>
  </SESSION>
  <WORKFLOW NAME="{wf_name}" ISVALID="YES">
    <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
    <TASKINSTANCE NAME="s_{map_name}" TASKNAME="s_{map_name}" TASKTYPE="Session"/>
    <WORKFLOWLINK FROMTASK="Start" TOTASK="s_{map_name}"/>
  </WORKFLOW>
</FOLDER>
</REPOSITORY>
</POWERMART>"""


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_e2e_closed_decode_case_and_incremental_warn_dbt_compile_and_build(
    dialect: str, tmp_path: Path
) -> None:
    xml_dir = tmp_path / "xml"
    xml_dir.mkdir()
    (xml_dir / "wf_full.xml").write_text(_closed_decode_xml(incremental=False), encoding="utf-8")
    (xml_dir / "wf_inc.xml").write_text(_closed_decode_xml(incremental=True), encoding="utf-8")

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / f"dbt_{dialect}"
    state_db = tmp_path / "state.db"

    rc_ing, ing = _run_cli_json(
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
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf)

    rc_conv, conv = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            dialect,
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

    models_yml = yaml.safe_load(
        (dbt_dir / "models/marts/crm/_crm__models.yml").read_text(encoding="utf-8")
    )
    by_name = {m["name"]: m for m in models_yml["models"]}

    full_cols = {c["name"]: c for c in by_name["tgt_segments_full"]["columns"]}
    assert full_cols["status"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["ACTIVE", "PENDING"]}}},
    ]
    assert full_cols["seg_label"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["ENTERPRISE", "SMB", "STARTER"]}}},
    ]
    assert full_cols["opt_flag"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": ["N", "Y"]}}}
    ]
    assert full_cols["tier_no"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": [0, 1, 2], "quote": False}}},
    ]
    assert "data_tests" not in full_cols["free_note"]

    inc_cols = {c["name"]: c for c in by_name["tgt_segments_inc"]["columns"]}
    assert inc_cols["status"]["data_tests"] == [
        "not_null",
        {
            "accepted_values": {
                "arguments": {"values": ["ACTIVE", "PENDING"]},
                "config": {"severity": "warn"},
            }
        },
    ]
    assert inc_cols["seg_label"]["data_tests"] == [
        "not_null",
        {
            "accepted_values": {
                "arguments": {"values": ["ENTERPRISE", "SMB", "STARTER"]},
                "config": {"severity": "warn"},
            }
        },
    ]
    assert inc_cols["opt_flag"]["data_tests"] == [
        {
            "accepted_values": {
                "arguments": {"values": ["N", "Y"]},
                "config": {"severity": "warn"},
            }
        }
    ]
    assert inc_cols["tier_no"]["data_tests"] == [
        "not_null",
        {
            "accepted_values": {
                "arguments": {"values": [0, 1, 2], "quote": False},
                "config": {"severity": "warn"},
            }
        },
    ]
    assert "data_tests" not in inc_cols["free_note"]

    from inf2dbt.ingest.splitter import load_ir_directory

    mappings, _ = load_ir_directory(ir_dir)
    static_rep = validate_project_directory(
        dbt_dir, mappings=mappings, target_dialect=dialect, schema_freeze=True
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    explain_rep = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]

    compile_rep = run_dbt_compile(dbt_dir, offline_stubs=True)
    assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]

    if dialect != "duckdb":
        return

    db_path = tmp_path / "live.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA crm; CREATE SCHEMA dbt_target;")
    con.execute(
        "CREATE TABLE crm.SRC_ACCTS AS SELECT * FROM (VALUES "
        "(1, 'ACTIVE', 1500), "
        "(2, 'PENDING', 250), "
        "(3, 'ACTIVE', 20), "
        "(4, 'CLOSED', 500)) t(acct_id, status, amt)"
    )
    con.close()

    prof_dir = tmp_path / "profiles"
    res_init = _run_dbt_cmd(dbt_dir, db_path, prof_dir, ["build"])
    assert res_init.returncode == 0, f"{res_init.stdout}\n{res_init.stderr}"
    assert "MissingArgumentsPropertyInGenericTestDeprecation" not in res_init.stdout
    assert "PropertyMovedToConfigDeprecation" not in res_init.stdout

    # Seed historical out-of-domain rows into the incremental target and re-run build:
    # incremental accepted_values must warn (exit 0) instead of breaking incremental builds.
    con = duckdb.connect(str(db_path))
    con.execute(
        "INSERT INTO dbt_target.tgt_segments_inc "
        "VALUES (99, 'LEGACY_STATUS', 'LEGACY_SEG', 'Z', 99, 'OLD')"
    )
    con.close()
    res_inc_warn = _run_dbt_cmd(
        dbt_dir, db_path, prof_dir, ["build", "--select", "tgt_segments_inc"]
    )
    assert res_inc_warn.returncode == 0, f"{res_inc_warn.stdout}\n{res_inc_warn.stderr}"
    assert "WARN" in res_inc_warn.stdout

    # Corrupting the full-refresh table must FAIL test enforcement (non-zero exit).
    con = duckdb.connect(str(db_path))
    con.execute(
        "INSERT INTO dbt_target.tgt_segments_full "
        "VALUES (99, 'ACTIVE', 'BAD_SEG', 'Y', 1, 'OLD')"
    )
    con.close()
    res_full_fail = _run_dbt_cmd(
        dbt_dir, db_path, prof_dir, ["test", "--select", "tgt_segments_full"]
    )
    assert res_full_fail.returncode != 0
    assert "accepted_values_tgt_segments_full_seg_label" in res_full_fail.stdout
