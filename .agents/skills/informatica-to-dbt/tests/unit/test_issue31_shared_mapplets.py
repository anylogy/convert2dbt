from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from combined_project import assert_project_contains, convert_exports
from corpus_conversion import CorpusConversion
from signing_helpers import approve_proposal_file, enable_test_trust

from inf2dbt.cli import main
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.mapplets import (
    _FORBIDDEN_MACRO_ARG_NAMES,
    inline_ctes_to_select,
    mapplet_base_slug,
    mapplet_default_model_name,
    safe_macro_arg_name,
    safe_macro_name,
)
from inf2dbt.ingest.splitter import load_ir_directory
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel
from inf2dbt.validate.dbt_validator import (
    find_dbt_executable,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.jinja_allowlist import RESERVED_NAMES
from inf2dbt.validate.static_validator import validate_project_directory

DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
    "DBT_DISABLE_VERSION_CHECK": "true",
}


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    err = io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = main(argv)
    raw = out.getvalue().strip()
    return rc, json.loads(raw) if raw else {}


def _approve_proposals(prop_dir: Path) -> None:
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf)


def _convert_xml_e2e(
    xml_text: str,
    work_dir: Path,
    *,
    filename: str = "fixture.xml",
    target_dialect: str = "duckdb",
    expect_rc: int | None = 0,
    mutate_proposals: Any = None,
) -> tuple[Path, Path, Path, dict[str, Any]]:
    work_dir.mkdir(parents=True, exist_ok=True)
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
    if mutate_proposals is not None:
        mutate_proposals(prop_dir)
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
    if expect_rc is not None:
        assert rc_conv == expect_rc, conv
    return dbt_dir, ir_dir, prop_dir, conv


def _run_dbt_build(
    dbt_dir: Path,
    duckdb_path: Path,
    profiles_dir: Path,
    *,
    check: bool = True,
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
    deps = subprocess.run(
        [dbt_exe, "deps", "--project-dir", str(dbt_dir), "--profiles-dir", str(profiles_dir)],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert deps.returncode == 0, f"dbt deps failed:\n{deps.stdout}\n{deps.stderr}"
    res = subprocess.run(
        [
            dbt_exe,
            "build",
            "--project-dir",
            str(dbt_dir),
            "--profiles-dir",
            str(profiles_dir),
        ],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    if check:
        assert res.returncode == 0, f"dbt build failed:\n{res.stdout}\n{res.stderr}"
    return res


def _validate_both_gates(dbt_dir: Path, ir_dir: Path, dialect: str) -> None:
    mappings, _ = load_ir_directory(ir_dir)
    rep = validate_project_directory(
        dbt_dir,
        mappings=mappings,
        target_dialect=dialect,
        schema_freeze=True,
    )
    assert rep.passed, [f"{d.code} {d.target_path}: {d.message}" for d in rep.diagnostics]
    exp_res = run_offline_duckdb_explain(dbt_dir, target_dialect=dialect)
    assert exp_res.passed, [f"{d.code} {d.target_path}: {d.message}" for d in exp_res.diagnostics]


def _shared_build_cases() -> dict[str, tuple[str, tuple[str, ...]]]:
    return {
        "fin.xml": (_EXPR_ONLY_SHARED_MAPPLET_XML, _EXPR_ONLY_SEED),
        "ops.xml": (_MULTI_INSTANCE_MAPPLET_XML, _MULTI_INSTANCE_SEED),
        "rev.xml": (_SHARED_SOURCE_TABULAR_MAPPLET_XML, _SHARED_SOURCE_TABULAR_SEED),
        "ledger.xml": (_TABULAR_MACRO_MAPPLET_XML, _TABULAR_MACRO_SEED),
        "solo.xml": (_SOLO_SOURCE_MAPPLET_XML, _SOLO_SEED),
        "bad.xml": (_AGG_TABULAR_MACRO_XML, _AGG_TABULAR_MACRO_SEED),
    }


@dataclass(frozen=True)
class _SharedBuild:
    dbt_dir: Path
    db_path: Path
    result: subprocess.CompletedProcess[str]

    def assert_ran_project_of(self, single_dbt_dir: Path) -> None:
        assert_project_contains(single_dbt_dir, self.dbt_dir)
        assert self.result.returncode == 0, (
            f"dbt build failed:\n{self.result.stdout}\n{self.result.stderr}"
        )

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()


@pytest.fixture(scope="module")
def shared_build(tmp_path_factory: pytest.TempPathFactory) -> _SharedBuild:
    cases = _shared_build_cases()
    work = tmp_path_factory.mktemp("issue31_duckdb")
    with pytest.MonkeyPatch.context() as mp:
        enable_test_trust(mp)
        dbt_dir, _ = convert_exports({name: xml for name, (xml, _) in cases.items()}, work)
    db_path = work / "shared.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        for _, seed in cases.values():
            for statement in seed:
                con.execute(statement)
    finally:
        con.close()
    result = _run_dbt_build(dbt_dir, db_path, work / "profiles", check=False)
    return _SharedBuild(dbt_dir=dbt_dir, db_path=db_path, result=result)


def test_mapplet_naming_reserved_args_and_cte_inliner() -> None:
    assert RESERVED_NAMES.issubset(_FORBIDDEN_MACRO_ARG_NAMES)

    assert mapplet_base_slug("mplt_Convert_Num_To_Prec7") == "convert_num_to_prec7"
    assert mapplet_base_slug("mpl_clean_amt") == "clean_amt"
    assert mapplet_base_slug("clean_amt") == "clean_amt"
    assert (
        mapplet_default_model_name("mplt_Convert_Num_To_Prec7", kind="model")
        == "int_mplt_convert_num_to_prec7"
    )
    assert (
        mapplet_default_model_name("mplt_Convert_Num_To_Prec7", kind="macro")
        == "mplt_convert_num_to_prec7"
    )
    assert safe_macro_name("ref") == "mplt_ref"
    assert safe_macro_name("123_calc") == "mplt_123_calc"

    used: set[str] = set()
    assert safe_macro_arg_name("TARGET", used) == "in_target"
    assert safe_macro_arg_name("source", used) == "in_source"
    assert safe_macro_arg_name("input_cte", used) == "in_input_cte"
    assert safe_macro_arg_name("amt", used) == "amt"
    assert safe_macro_arg_name("amt", used) == "amt_2"

    inlined = inline_ctes_to_select(
        [
            ("s1", "select 'from s1' as note, id from {{ input_cte }} -- from s1"),
            ("s2", "select note, id from s1 where id > 0"),
        ],
        "select id from s2",
    )
    assert inlined is not None
    assert "'from s1'" in inlined
    assert "-- from s1" in inlined
    assert " as s1" not in inlined.lower()
    assert " as s2" not in inlined.lower()
    assert ") s1" in inlined
    assert ") s2" in inlined

    capped = inline_ctes_to_select(
        [("s1", "select " + "x" * 200)], "select * from s1", max_chars=50
    )
    assert capped is None


_EXPR_ONLY_SHARED_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_CUSTOMERS" DATABASETYPE="Oracle" DBDNAME="CRM_DB">
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="CUST_CODE" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="RAW_NAME" DATATYPE="string" PRECISION="50" SCALE="0"/>
        <SOURCEFIELD NAME="RAW_BAL" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_VENDORS" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="VEND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="VEND_NAME" DATATYPE="string" PRECISION="50" SCALE="0"/>
        <SOURCEFIELD NAME="PAYABLE_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
        <SOURCEFIELD NAME="BONUS_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="DIM_CUSTOMERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="CUST_CODE" DATATYPE="string" PRECISION="20" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="CLEAN_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
          NULLABLE="NULL"/>
        <TARGETFIELD NAME="NET_BAL" DATATYPE="decimal" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      <TARGET NAME="DIM_VENDORS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="VEND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="CLEAN_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
          NULLABLE="NULL"/>
        <TARGETFIELD NAME="NET_PAYABLE" DATATYPE="decimal" PRECISION="12" SCALE="2"
          NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_Clean_Money">
        <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
          <!-- Deliberately stale string type on IN_AMT to verify Mapplet wrapper reconciliation -->
          <TRANSFORMFIELD NAME="TARGET" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_BONUS" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_Initial" TYPE="Expression">
          <TRANSFORMFIELD NAME="TARGET" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT" EXPRESSION="TARGET"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT" EXPRESSION="IN_AMT"/>
          <TRANSFORMFIELD NAME="IN_BONUS" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT" EXPRESSION="IN_BONUS"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_Calc" TYPE="Expression">
          <TRANSFORMFIELD NAME="TARGET" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="IN_BONUS" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="v_TRIMMED" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="LOCAL VARIABLE" EXPRESSION="LTRIM(RTRIM(TARGET))"/>
          <TRANSFORMFIELD NAME="v_SAFE_BONUS" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="LOCAL VARIABLE" EXPRESSION="IIF(ISNULL(IN_BONUS), 0, IN_BONUS)"/>
          <TRANSFORMFIELD NAME="o_CLEAN_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="OUTPUT" EXPRESSION="UPPER(v_TRIMMED)"/>
          <TRANSFORMFIELD NAME="o_NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT"
            EXPRESSION="ROUND(IIF(ISNULL(IN_AMT), 0, IN_AMT) + v_SAFE_BONUS, 2)"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="mplt_Clean_Money" TYPE="Mapplet" REUSABLE="YES">
          <TRANSFORMFIELD NAME="TARGET" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT" MAPPLETGROUP="INPUT" REF_FIELD="TARGET"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT" MAPPLETGROUP="INPUT" REF_FIELD="IN_AMT"/>
          <TRANSFORMFIELD NAME="IN_BONUS" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT" MAPPLETGROUP="INPUT" REF_FIELD="IN_BONUS"/>
          <TRANSFORMFIELD NAME="OUT_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="OUTPUT" MAPPLETGROUP="OUTPUT" REF_FIELD="OUT_NAME"/>
          <TRANSFORMFIELD NAME="OUT_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" MAPPLETGROUP="OUTPUT" REF_FIELD="OUT_AMT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
          TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="exp_Initial" TRANSFORMATION_NAME="exp_Initial"
          TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="exp_Calc" TRANSFORMATION_NAME="exp_Calc" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="TARGET" TOINSTANCE="exp_Initial"
          TOFIELD="TARGET"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="exp_Initial"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_BONUS" TOINSTANCE="exp_Initial"
          TOFIELD="IN_BONUS"/>
        <CONNECTOR FROMINSTANCE="exp_Initial" FROMFIELD="TARGET" TOINSTANCE="exp_Calc"
          TOFIELD="TARGET"/>
        <CONNECTOR FROMINSTANCE="exp_Initial" FROMFIELD="IN_AMT" TOINSTANCE="exp_Calc"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="exp_Initial" FROMFIELD="IN_BONUS" TOINSTANCE="exp_Calc"
          TOFIELD="IN_BONUS"/>
        <CONNECTOR FROMINSTANCE="exp_Calc" FROMFIELD="o_CLEAN_NAME" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_NAME"/>
        <CONNECTOR FROMINSTANCE="exp_Calc" FROMFIELD="o_NET_AMT" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_AMT"/>
      </MAPPLET>
      <MAPPING NAME="m_load_customers">
        <TRANSFORMATION NAME="SQ_CUSTOMERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_CODE" DATATYPE="string" PRECISION="20" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="RAW_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="RAW_BAL" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_CUSTOMERS" TRANSFORMATION_NAME="SRC_CUSTOMERS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_CUSTOMERS" TRANSFORMATION_NAME="SQ_CUSTOMERS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_CUSTOMERS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_cust" TRANSFORMATION_NAME="mplt_Clean_Money"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="DIM_CUSTOMERS" TRANSFORMATION_NAME="DIM_CUSTOMERS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_ID" TOINSTANCE="SQ_CUSTOMERS"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_CODE" TOINSTANCE="SQ_CUSTOMERS"
          TOFIELD="CUST_CODE"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="RAW_NAME" TOINSTANCE="SQ_CUSTOMERS"
          TOFIELD="RAW_NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="RAW_BAL" TOINSTANCE="SQ_CUSTOMERS"
          TOFIELD="RAW_BAL"/>
        <!-- Deliberately leave IN_BONUS unconnected on customer caller -->
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="RAW_NAME" TOINSTANCE="mp_cust"
          TOFIELD="TARGET"/>
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="RAW_BAL" TOINSTANCE="mp_cust"
          TOFIELD="IN_AMT"/>
        <!-- Bypass CUST_ID and CUST_CODE around the mapplet -->
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="CUST_ID" TOINSTANCE="DIM_CUSTOMERS"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_CUSTOMERS" FROMFIELD="CUST_CODE" TOINSTANCE="DIM_CUSTOMERS"
          TOFIELD="CUST_CODE"/>
        <CONNECTOR FROMINSTANCE="mp_cust" FROMFIELD="OUT_NAME" TOINSTANCE="DIM_CUSTOMERS"
          TOFIELD="CLEAN_NAME"/>
        <CONNECTOR FROMINSTANCE="mp_cust" FROMFIELD="OUT_AMT" TOINSTANCE="DIM_CUSTOMERS"
          TOFIELD="NET_BAL"/>
      </MAPPING>
      <MAPPING NAME="m_load_vendors">
        <TRANSFORMATION NAME="SQ_VENDORS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="VEND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="REGION" DATATYPE="string" PRECISION="20" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="VEND_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="PAYABLE_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="BONUS_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_VENDORS" TRANSFORMATION_NAME="SRC_VENDORS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_VENDORS" TRANSFORMATION_NAME="SQ_VENDORS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_VENDORS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_vend" TRANSFORMATION_NAME="mplt_Clean_Money"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="DIM_VENDORS" TRANSFORMATION_NAME="DIM_VENDORS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_VENDORS" FROMFIELD="VEND_ID" TOINSTANCE="SQ_VENDORS"
          TOFIELD="VEND_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_VENDORS" FROMFIELD="REGION" TOINSTANCE="SQ_VENDORS"
          TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="SRC_VENDORS" FROMFIELD="VEND_NAME" TOINSTANCE="SQ_VENDORS"
          TOFIELD="VEND_NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_VENDORS" FROMFIELD="PAYABLE_AMT" TOINSTANCE="SQ_VENDORS"
          TOFIELD="PAYABLE_AMT"/>
        <CONNECTOR FROMINSTANCE="SRC_VENDORS" FROMFIELD="BONUS_AMT" TOINSTANCE="SQ_VENDORS"
          TOFIELD="BONUS_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_VENDORS" FROMFIELD="VEND_NAME" TOINSTANCE="mp_vend"
          TOFIELD="TARGET"/>
        <CONNECTOR FROMINSTANCE="SQ_VENDORS" FROMFIELD="PAYABLE_AMT" TOINSTANCE="mp_vend"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_VENDORS" FROMFIELD="BONUS_AMT" TOINSTANCE="mp_vend"
          TOFIELD="IN_BONUS"/>
        <CONNECTOR FROMINSTANCE="SQ_VENDORS" FROMFIELD="VEND_ID" TOINSTANCE="DIM_VENDORS"
          TOFIELD="VEND_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_VENDORS" FROMFIELD="REGION" TOINSTANCE="DIM_VENDORS"
          TOFIELD="REGION"/>
        <CONNECTOR FROMINSTANCE="mp_vend" FROMFIELD="OUT_NAME" TOINSTANCE="DIM_VENDORS"
          TOFIELD="CLEAN_NAME"/>
        <CONNECTOR FROMINSTANCE="mp_vend" FROMFIELD="OUT_AMT" TOINSTANCE="DIM_VENDORS"
          TOFIELD="NET_PAYABLE"/>
      </MAPPING>
      <WORKFLOW NAME="wf_fin_shared">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_cust" MAPPINGNAME="m_load_customers"/>
        <SESSION NAME="s_vend" MAPPINGNAME="m_load_vendors"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_cust" TASKNAME="s_cust" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_vend" TASKNAME="s_vend" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_cust"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_vend"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_EXPR_ONLY_SEED = (
    "CREATE SCHEMA IF NOT EXISTS crm",
    "CREATE SCHEMA IF NOT EXISTS erp",
    "CREATE TABLE crm.src_customers "
    "(cust_id INTEGER, cust_code VARCHAR, raw_name VARCHAR, raw_bal DECIMAL(12,2));",
    "INSERT INTO crm.src_customers VALUES "
    "(1, 'C01', '  alice smith  ', 100.456), (2, 'C02', ' bob ', NULL);",
    "CREATE TABLE erp.src_vendors "
    "(vend_id INTEGER, region VARCHAR, vend_name VARCHAR, "
    "payable_amt DECIMAL(12,2), bonus_amt DECIMAL(12,2));",
    "INSERT INTO erp.src_vendors VALUES "
    "(10, 'EU', ' acme corp ', 250.25, 10.50), (20, 'US', '  beta  ', 50.00, NULL);",
)


def test_expression_only_shared_mapplet_macro_duckdb_and_oracle_e2e(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _EXPR_ONLY_SHARED_MAPPLET_XML, tmp_path / "duckdb_run", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv
    assert not [d for d in conv.get("diagnostics", []) if d["severity"] == "ERROR"]

    macro_file = dbt_dir / "macros" / "mapplets" / "mplt_clean_money.sql"
    assert macro_file.is_file()
    assert not list((dbt_dir / "models" / "intermediate").rglob("*mplt*.sql")) if (
        dbt_dir / "models" / "intermediate"
    ).is_dir() else True

    macro_text = macro_file.read_text(encoding="utf-8")
    assert "{% macro mplt_clean_money(" in macro_text
    assert "in_target=" in macro_text
    assert "passthrough_cols=[]" in macro_text

    cust_sql = (dbt_dir / "models" / "marts" / "fin" / "dim_customers.sql").read_text(
        encoding="utf-8"
    )
    vend_sql = (dbt_dir / "models" / "marts" / "fin" / "dim_vendors.sql").read_text(
        encoding="utf-8"
    )
    assert "mplt_clean_money(" in cust_sql
    assert "mplt_clean_money(" in vend_sql
    assert "TODO(inf2dbt)" not in cust_sql
    assert "TODO(inf2dbt)" not in vend_sql

    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    cust_rows = shared_build.rows(
        "SELECT cust_id, cust_code, clean_name, CAST(net_bal AS DOUBLE) "
        "FROM dbt_target.dim_customers ORDER BY cust_id"
    )
    assert cust_rows == [
        (1, "C01", "ALICE SMITH", pytest.approx(100.46)),
        (2, "C02", "BOB", pytest.approx(0.0)),
    ]
    vend_rows = shared_build.rows(
        "SELECT vend_id, region, clean_name, CAST(net_payable AS DOUBLE) "
        "FROM dbt_target.dim_vendors ORDER BY vend_id"
    )
    assert vend_rows == [
        (10, "EU", "ACME CORP", pytest.approx(260.75)),
        (20, "US", "BETA", pytest.approx(50.0)),
    ]

    dbt_ora, ir_ora, _, conv_ora = _convert_xml_e2e(
        _EXPR_ONLY_SHARED_MAPPLET_XML, tmp_path / "oracle_run", target_dialect="oracle"
    )
    assert conv_ora["status"] == "PASS", conv_ora
    _validate_both_gates(dbt_ora, ir_ora, "oracle")


_MULTI_INSTANCE_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="OPS" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_WIDE" DATABASETYPE="Oracle" DBDNAME="OPS_DB">
        <SOURCEFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="A1" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <SOURCEFIELD NAME="A2" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <SOURCEFIELD NAME="B1" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <SOURCEFIELD NAME="B2" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <SOURCEFIELD NAME="C1" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <SOURCEFIELD NAME="C2" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_NARROW" DATABASETYPE="Oracle" DBDNAME="OPS_DB">
        <SOURCEFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="X1" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TGT_WIDE" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="TOTAL_SCALED" DATATYPE="decimal" PRECISION="12" SCALE="2"
          NULLABLE="NULL"/>
      </TARGET>
      <TARGET NAME="TGT_NARROW" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="SCALED_X1" DATATYPE="decimal" PRECISION="12" SCALE="2"
          NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_scale_pair">
        <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="IN_1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_2" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_scale" TYPE="Expression">
          <TRANSFORMFIELD NAME="IN_1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="IN_2" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_1" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="IIF(ISNULL(IN_1), 0, IN_1 * 2)"/>
          <TRANSFORMFIELD NAME="OUT_2" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="IIF(ISNULL(IN_2), 0, IN_2 * 3)"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_1" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_2" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
          TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="exp_scale" TRANSFORMATION_NAME="exp_scale"
          TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_1" TOINSTANCE="exp_scale" TOFIELD="IN_1"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_2" TOINSTANCE="exp_scale" TOFIELD="IN_2"/>
        <CONNECTOR FROMINSTANCE="exp_scale" FROMFIELD="OUT_1" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_1"/>
        <CONNECTOR FROMINSTANCE="exp_scale" FROMFIELD="OUT_2" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_2"/>
      </MAPPLET>
      <MAPPING NAME="m_wide">
        <TRANSFORMATION NAME="SQ_WIDE" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="A1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="A2" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="B1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="B2" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="C1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="C2" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_sum" TYPE="Expression">
          <TRANSFORMFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="PA1" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="PA2" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="PB1" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="PB2" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="PC1" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="PC2" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="TOTAL_SCALED" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="PA1 + PA2 + PB1 + PB2 + PC1 + PC2"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_WIDE" TRANSFORMATION_NAME="SRC_WIDE"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_WIDE" TRANSFORMATION_NAME="SQ_WIDE"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_WIDE"/>
        </INSTANCE>
        <INSTANCE NAME="mp_a" TRANSFORMATION_NAME="mplt_scale_pair" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="mp_b" TRANSFORMATION_NAME="mplt_scale_pair" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="mp_c" TRANSFORMATION_NAME="mplt_scale_pair" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="exp_sum" TRANSFORMATION_NAME="exp_sum" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TGT_WIDE" TRANSFORMATION_NAME="TGT_WIDE"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="ROW_ID" TOINSTANCE="SQ_WIDE"
          TOFIELD="ROW_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="A1" TOINSTANCE="SQ_WIDE" TOFIELD="A1"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="A2" TOINSTANCE="SQ_WIDE" TOFIELD="A2"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="B1" TOINSTANCE="SQ_WIDE" TOFIELD="B1"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="B2" TOINSTANCE="SQ_WIDE" TOFIELD="B2"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="C1" TOINSTANCE="SQ_WIDE" TOFIELD="C1"/>
        <CONNECTOR FROMINSTANCE="SRC_WIDE" FROMFIELD="C2" TOINSTANCE="SQ_WIDE" TOFIELD="C2"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="A1" TOINSTANCE="mp_a" TOFIELD="IN_1"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="A2" TOINSTANCE="mp_a" TOFIELD="IN_2"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="B1" TOINSTANCE="mp_b" TOFIELD="IN_1"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="B2" TOINSTANCE="mp_b" TOFIELD="IN_2"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="C1" TOINSTANCE="mp_c" TOFIELD="IN_1"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="C2" TOINSTANCE="mp_c" TOFIELD="IN_2"/>
        <CONNECTOR FROMINSTANCE="SQ_WIDE" FROMFIELD="ROW_ID" TOINSTANCE="exp_sum"
          TOFIELD="ROW_ID"/>
        <CONNECTOR FROMINSTANCE="mp_a" FROMFIELD="OUT_1" TOINSTANCE="exp_sum" TOFIELD="PA1"/>
        <CONNECTOR FROMINSTANCE="mp_a" FROMFIELD="OUT_2" TOINSTANCE="exp_sum" TOFIELD="PA2"/>
        <CONNECTOR FROMINSTANCE="mp_b" FROMFIELD="OUT_1" TOINSTANCE="exp_sum" TOFIELD="PB1"/>
        <CONNECTOR FROMINSTANCE="mp_b" FROMFIELD="OUT_2" TOINSTANCE="exp_sum" TOFIELD="PB2"/>
        <CONNECTOR FROMINSTANCE="mp_c" FROMFIELD="OUT_1" TOINSTANCE="exp_sum" TOFIELD="PC1"/>
        <CONNECTOR FROMINSTANCE="mp_c" FROMFIELD="OUT_2" TOINSTANCE="exp_sum" TOFIELD="PC2"/>
        <CONNECTOR FROMINSTANCE="exp_sum" FROMFIELD="ROW_ID" TOINSTANCE="TGT_WIDE"
          TOFIELD="ROW_ID"/>
        <CONNECTOR FROMINSTANCE="exp_sum" FROMFIELD="TOTAL_SCALED" TOINSTANCE="TGT_WIDE"
          TOFIELD="TOTAL_SCALED"/>
      </MAPPING>
      <MAPPING NAME="m_narrow">
        <TRANSFORMATION NAME="SQ_NARROW" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ROW_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="X1" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_NARROW" TRANSFORMATION_NAME="SRC_NARROW"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_NARROW" TRANSFORMATION_NAME="SQ_NARROW"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_NARROW"/>
        </INSTANCE>
        <INSTANCE NAME="mp_d" TRANSFORMATION_NAME="mplt_scale_pair" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="TGT_NARROW" TRANSFORMATION_NAME="TGT_NARROW"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_NARROW" FROMFIELD="ROW_ID" TOINSTANCE="SQ_NARROW"
          TOFIELD="ROW_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_NARROW" FROMFIELD="X1" TOINSTANCE="SQ_NARROW" TOFIELD="X1"/>
        <CONNECTOR FROMINSTANCE="SQ_NARROW" FROMFIELD="X1" TOINSTANCE="mp_d" TOFIELD="IN_1"/>
        <CONNECTOR FROMINSTANCE="SQ_NARROW" FROMFIELD="ROW_ID" TOINSTANCE="TGT_NARROW"
          TOFIELD="ROW_ID"/>
        <CONNECTOR FROMINSTANCE="mp_d" FROMFIELD="OUT_1" TOINSTANCE="TGT_NARROW"
          TOFIELD="SCALED_X1"/>
      </MAPPING>
      <WORKFLOW NAME="wf_ops_multi">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_wide" MAPPINGNAME="m_wide"/>
        <SESSION NAME="s_narrow" MAPPINGNAME="m_narrow"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_wide" TASKNAME="s_wide" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_narrow" TASKNAME="s_narrow" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_wide"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_narrow"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_MULTI_INSTANCE_SEED = (
    "CREATE SCHEMA IF NOT EXISTS ops",
    "CREATE TABLE ops.src_wide (row_id INTEGER, a1 DECIMAL(10,2), a2 DECIMAL(10,2), "
    "b1 DECIMAL(10,2), b2 DECIMAL(10,2), c1 DECIMAL(10,2), c2 DECIMAL(10,2));",
    "INSERT INTO ops.src_wide VALUES (1, 1, 2, 3, 4, 5, 6);",
    "CREATE TABLE ops.src_narrow (row_id INTEGER, x1 DECIMAL(10,2));",
    "INSERT INTO ops.src_narrow VALUES (7, 12.50);",
)


def test_parallel_multi_instance_mapplet_calls_execute_in_duckdb(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _MULTI_INSTANCE_MAPPLET_XML, tmp_path / "run", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv
    assert (dbt_dir / "macros" / "mapplets" / "mplt_scale_pair.sql").is_file()
    wide_sql = (dbt_dir / "models" / "marts" / "ops" / "tgt_wide.sql").read_text(encoding="utf-8")
    assert wide_sql.count("mplt_scale_pair(") == 3
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    assert shared_build.rows(
        "SELECT row_id, CAST(total_scaled AS DOUBLE) FROM dbt_target.tgt_wide"
    ) == [(1, pytest.approx(54.0))]
    assert shared_build.rows(
        "SELECT row_id, CAST(scaled_x1 AS DOUBLE) FROM dbt_target.tgt_narrow"
    ) == [(7, pytest.approx(25.0))]


_SOURCE_BEARING_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="SALES" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_CUSTOMERS" DATABASETYPE="Oracle" DBDNAME="CRM_DB">
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"/>
        <SOURCEFIELD NAME="STATUS" DATATYPE="string" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <SOURCE NAME="SRC_ORDERS" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_INVOICES" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="FCT_ORDERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
          NULLABLE="NULL"/>
      </TARGET>
      <TARGET NAME="FCT_INVOICES" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_Active_Customers">
        <TRANSFORMATION NAME="SQ_CUST" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="STATUS" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="FIL_ACTIVE" TYPE="Filter">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="STATUS" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Filter Condition" VALUE="STATUS = 'ACTIVE'"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="EXP_NORM" TYPE="Expression">
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="CLEAN_CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="OUTPUT" EXPRESSION="UPPER(LTRIM(RTRIM(CUST_NAME)))"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_CUSTOMERS" TRANSFORMATION_NAME="SRC_CUSTOMERS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="CRM_DB"/>
        <INSTANCE NAME="SQ_CUST" TRANSFORMATION_NAME="SQ_CUST"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_CUSTOMERS"/>
        </INSTANCE>
        <INSTANCE NAME="FIL_ACTIVE" TRANSFORMATION_NAME="FIL_ACTIVE" TRANSFORMATION_TYPE="Filter"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="EXP_NORM" TRANSFORMATION_NAME="EXP_NORM" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_ID" TOINSTANCE="SQ_CUST"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="CUST_NAME" TOINSTANCE="SQ_CUST"
          TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_CUSTOMERS" FROMFIELD="STATUS" TOINSTANCE="SQ_CUST"
          TOFIELD="STATUS"/>
        <CONNECTOR FROMINSTANCE="SQ_CUST" FROMFIELD="CUST_ID" TOINSTANCE="FIL_ACTIVE"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_CUST" FROMFIELD="CUST_NAME" TOINSTANCE="FIL_ACTIVE"
          TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_CUST" FROMFIELD="STATUS" TOINSTANCE="FIL_ACTIVE"
          TOFIELD="STATUS"/>
        <CONNECTOR FROMINSTANCE="FIL_ACTIVE" FROMFIELD="CUST_ID" TOINSTANCE="EXP_NORM"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="FIL_ACTIVE" FROMFIELD="CUST_NAME" TOINSTANCE="EXP_NORM"
          TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="EXP_NORM" FROMFIELD="CUST_ID" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="EXP_NORM" FROMFIELD="CLEAN_CUST_NAME" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_CUST_NAME"/>
      </MAPPLET>
      <MAPPING NAME="m_orders">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="JNR_ORD" TYPE="Joiner">
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="M_CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="D_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="ORDER_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Join Type" VALUE="Normal Join"/>
          <TABLEATTRIBUTE NAME="Join Condition" VALUE="M_CUST_ID = D_CUST_ID"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ORDERS" TRANSFORMATION_NAME="SRC_ORDERS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ORDERS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_cust_ord" TRANSFORMATION_NAME="mplt_Active_Customers"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="JNR_ORD" TRANSFORMATION_NAME="JNR_ORD" TRANSFORMATION_TYPE="Joiner"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FCT_ORDERS" TRANSFORMATION_NAME="FCT_ORDERS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="SQ_ORDERS"
          TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="CUST_ID" TOINSTANCE="SQ_ORDERS"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_AMT" TOINSTANCE="SQ_ORDERS"
          TOFIELD="ORDER_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_cust_ord" FROMFIELD="OUT_CUST_ID" TOINSTANCE="JNR_ORD"
          TOFIELD="M_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="mp_cust_ord" FROMFIELD="OUT_CUST_NAME" TOINSTANCE="JNR_ORD"
          TOFIELD="M_CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="JNR_ORD"
          TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="CUST_ID" TOINSTANCE="JNR_ORD"
          TOFIELD="D_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_AMT" TOINSTANCE="JNR_ORD"
          TOFIELD="ORDER_AMT"/>
        <CONNECTOR FROMINSTANCE="JNR_ORD" FROMFIELD="ORDER_ID" TOINSTANCE="FCT_ORDERS"
          TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="JNR_ORD" FROMFIELD="M_CUST_NAME" TOINSTANCE="FCT_ORDERS"
          TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="JNR_ORD" FROMFIELD="ORDER_AMT" TOINSTANCE="FCT_ORDERS"
          TOFIELD="ORDER_AMT"/>
      </MAPPING>
      <MAPPING NAME="m_invoices">
        <TRANSFORMATION NAME="SQ_INVOICES" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="JNR_INV" TYPE="Joiner">
          <TRANSFORMFIELD NAME="M_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="M_CUST_NAME" DATATYPE="string" PRECISION="50" SCALE="0"
            PORTTYPE="INPUT/OUTPUT/MASTER"/>
          <TRANSFORMFIELD NAME="INV_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="D_CUST_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="INV_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Join Type" VALUE="Normal Join"/>
          <TABLEATTRIBUTE NAME="Join Condition" VALUE="M_CUST_ID = D_CUST_ID"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_INVOICES" TRANSFORMATION_NAME="SRC_INVOICES"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_INVOICES" TRANSFORMATION_NAME="SQ_INVOICES"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_INVOICES"/>
        </INSTANCE>
        <INSTANCE NAME="mp_cust_inv" TRANSFORMATION_NAME="mplt_Active_Customers"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="JNR_INV" TRANSFORMATION_NAME="JNR_INV" TRANSFORMATION_TYPE="Joiner"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FCT_INVOICES" TRANSFORMATION_NAME="FCT_INVOICES"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_INVOICES" FROMFIELD="INV_ID" TOINSTANCE="SQ_INVOICES"
          TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_INVOICES" FROMFIELD="CUST_ID" TOINSTANCE="SQ_INVOICES"
          TOFIELD="CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_INVOICES" FROMFIELD="INV_AMT" TOINSTANCE="SQ_INVOICES"
          TOFIELD="INV_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_cust_inv" FROMFIELD="OUT_CUST_ID" TOINSTANCE="JNR_INV"
          TOFIELD="M_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="mp_cust_inv" FROMFIELD="OUT_CUST_NAME" TOINSTANCE="JNR_INV"
          TOFIELD="M_CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_INVOICES" FROMFIELD="INV_ID" TOINSTANCE="JNR_INV"
          TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_INVOICES" FROMFIELD="CUST_ID" TOINSTANCE="JNR_INV"
          TOFIELD="D_CUST_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_INVOICES" FROMFIELD="INV_AMT" TOINSTANCE="JNR_INV"
          TOFIELD="INV_AMT"/>
        <CONNECTOR FROMINSTANCE="JNR_INV" FROMFIELD="INV_ID" TOINSTANCE="FCT_INVOICES"
          TOFIELD="INV_ID"/>
        <CONNECTOR FROMINSTANCE="JNR_INV" FROMFIELD="M_CUST_NAME" TOINSTANCE="FCT_INVOICES"
          TOFIELD="CUST_NAME"/>
        <CONNECTOR FROMINSTANCE="JNR_INV" FROMFIELD="INV_AMT" TOINSTANCE="FCT_INVOICES"
          TOFIELD="INV_AMT"/>
      </MAPPING>
      <WORKFLOW NAME="wf_sales">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_orders" MAPPINGNAME="m_orders"/>
        <SESSION NAME="s_invoices" MAPPINGNAME="m_invoices"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_orders" TASKNAME="s_orders" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_invoices" TASKNAME="s_invoices" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_orders"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_invoices"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def test_source_bearing_shared_mapplet_emits_one_int_mplt_model_and_executes(
    tmp_path: Path,
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _SOURCE_BEARING_MAPPLET_XML, tmp_path / "duckdb_run", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv

    shared_model = (
        dbt_dir / "models" / "intermediate" / "shared" / "int_mplt_active_customers.sql"
    )
    assert shared_model.is_file()
    shared_sql = shared_model.read_text(encoding="utf-8")
    assert "select *" not in shared_sql.lower()
    assert "stg_crm__src_customers" in shared_sql
    assert "'ACTIVE'" in shared_sql
    assert "out_cust_id" in shared_sql.lower()
    assert "out_cust_name" in shared_sql.lower()

    ord_sql = (dbt_dir / "models" / "marts" / "sales" / "fct_orders.sql").read_text(
        encoding="utf-8"
    )
    inv_sql = (dbt_dir / "models" / "marts" / "sales" / "fct_invoices.sql").read_text(
        encoding="utf-8"
    )
    assert "ref('int_mplt_active_customers')" in ord_sql
    assert "ref('int_mplt_active_customers')" in inv_sql

    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    db_path = tmp_path / "src_mplt.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE SCHEMA crm; CREATE SCHEMA erp;")
        con.execute(
            "CREATE TABLE crm.src_customers (cust_id INTEGER, cust_name VARCHAR, status VARCHAR);"
        )
        con.execute(
            "INSERT INTO crm.src_customers VALUES "
            "(1, '  alice ', 'ACTIVE'), (2, 'bob', 'INACTIVE'), (3, ' carol ', 'ACTIVE');"
        )
        con.execute(
            "CREATE TABLE erp.src_orders "
            "(order_id INTEGER, cust_id INTEGER, order_amt DECIMAL(12,2));"
        )
        con.execute("INSERT INTO erp.src_orders VALUES (101, 1, 50.00), (102, 2, 75.00);")
        con.execute(
            "CREATE TABLE erp.src_invoices "
            "(inv_id INTEGER, cust_id INTEGER, inv_amt DECIMAL(12,2));"
        )
        con.execute("INSERT INTO erp.src_invoices VALUES (201, 3, 99.50), (202, 2, 10.00);")
    finally:
        con.close()

    _run_dbt_build(dbt_dir, db_path, tmp_path / "profiles_src")

    con = duckdb.connect(str(db_path))
    try:
        assert con.execute(
            "SELECT order_id, cust_name, CAST(order_amt AS DOUBLE) FROM dbt_target.fct_orders"
        ).fetchall() == [(101, "ALICE", pytest.approx(50.0))]
        assert con.execute(
            "SELECT inv_id, cust_name, CAST(inv_amt AS DOUBLE) FROM dbt_target.fct_invoices"
        ).fetchall() == [(201, "CAROL", pytest.approx(99.5))]
    finally:
        con.close()

    dbt_ora, ir_ora, _, conv_ora = _convert_xml_e2e(
        _SOURCE_BEARING_MAPPLET_XML, tmp_path / "oracle_run", target_dialect="oracle"
    )
    assert conv_ora["status"] == "PASS", conv_ora
    _validate_both_gates(dbt_ora, ir_ora, "oracle")


_SHARED_SOURCE_TABULAR_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="REV" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_ORDERS" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="FCT_TIER_SUMMARY" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="TOTAL_NET" DATATYPE="decimal" PRECISION="12" SCALE="2"
          NULLABLE="NULL"/>
      </TARGET>
      <TARGET NAME="FCT_VALID_ORDERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_Valid_Orders">
        <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="IN_ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="FIL_POS" TYPE="Filter">
          <TRANSFORMFIELD NAME="IN_ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Filter Condition" VALUE="IN_AMT &gt; 0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="LKP_TIER" TYPE="Lookup Procedure">
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="LOOKUP/OUTPUT"/>
          <TRANSFORMFIELD NAME="MULT" DATATYPE="decimal" PRECISION="6" SCALE="2"
            PORTTYPE="LOOKUP/OUTPUT" DEFAULTVALUE="1.0"/>
          <TRANSFORMFIELD NAME="IN_TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TABLEATTRIBUTE NAME="Lookup table name" VALUE="DIM_TIER"/>
          <TABLEATTRIBUTE NAME="Lookup condition" VALUE="TIER_CODE = IN_TIER_CODE"/>
          <TABLEATTRIBUTE NAME="Lookup policy on multiple match" VALUE="Use First Value"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="EXP_NET" TYPE="Expression">
          <TRANSFORMFIELD NAME="IN_ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="MULT" DATATYPE="decimal" PRECISION="6" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="ROUND(IN_AMT * MULT, 2)"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
          TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FIL_POS" TRANSFORMATION_NAME="FIL_POS" TRANSFORMATION_TYPE="Filter"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="LKP_TIER" TRANSFORMATION_NAME="LKP_TIER"
          TRANSFORMATION_TYPE="Lookup Procedure" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="EXP_NET" TRANSFORMATION_NAME="EXP_NET" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ORDER_ID" TOINSTANCE="FIL_POS"
          TOFIELD="IN_ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_TIER_CODE" TOINSTANCE="FIL_POS"
          TOFIELD="IN_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="FIL_POS" TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_TIER_CODE" TOINSTANCE="LKP_TIER"
          TOFIELD="IN_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_ORDER_ID" TOINSTANCE="EXP_NET"
          TOFIELD="IN_ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_TIER_CODE" TOINSTANCE="EXP_NET"
          TOFIELD="IN_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_AMT" TOINSTANCE="EXP_NET"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="LKP_TIER" FROMFIELD="MULT" TOINSTANCE="EXP_NET" TOFIELD="MULT"/>
        <CONNECTOR FROMINSTANCE="EXP_NET" FROMFIELD="IN_ORDER_ID" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="EXP_NET" FROMFIELD="IN_TIER_CODE" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="EXP_NET" FROMFIELD="NET_AMT" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_NET_AMT"/>
      </MAPPLET>
      <MAPPING NAME="m_tier_summary">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="AGG_TIER" TYPE="Aggregator">
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT" EXPRESSIONTYPE="GROUPBY"/>
          <TRANSFORMFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="TOTAL_NET" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="SUM(NET_AMT)"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ORDERS" TRANSFORMATION_NAME="SRC_ORDERS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ORDERS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_valid_1" TRANSFORMATION_NAME="mplt_Valid_Orders"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="AGG_TIER" TRANSFORMATION_NAME="AGG_TIER" TRANSFORMATION_TYPE="Aggregator"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FCT_TIER_SUMMARY" TRANSFORMATION_NAME="FCT_TIER_SUMMARY"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="SQ_ORDERS"
          TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="TIER_CODE" TOINSTANCE="SQ_ORDERS"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="AMT" TOINSTANCE="SQ_ORDERS"
          TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="mp_valid_1"
          TOFIELD="IN_ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="TIER_CODE" TOINSTANCE="mp_valid_1"
          TOFIELD="IN_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="AMT" TOINSTANCE="mp_valid_1"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_valid_1" FROMFIELD="OUT_TIER_CODE" TOINSTANCE="AGG_TIER"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="mp_valid_1" FROMFIELD="OUT_NET_AMT" TOINSTANCE="AGG_TIER"
          TOFIELD="NET_AMT"/>
        <CONNECTOR FROMINSTANCE="AGG_TIER" FROMFIELD="TIER_CODE" TOINSTANCE="FCT_TIER_SUMMARY"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="AGG_TIER" FROMFIELD="TOTAL_NET" TOINSTANCE="FCT_TIER_SUMMARY"
          TOFIELD="TOTAL_NET"/>
      </MAPPING>
      <MAPPING NAME="m_valid_detail">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ORDERS" TRANSFORMATION_NAME="SRC_ORDERS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ORDERS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_valid_2" TRANSFORMATION_NAME="mplt_Valid_Orders"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="FCT_VALID_ORDERS" TRANSFORMATION_NAME="FCT_VALID_ORDERS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="SQ_ORDERS"
          TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="TIER_CODE" TOINSTANCE="SQ_ORDERS"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SRC_ORDERS" FROMFIELD="AMT" TOINSTANCE="SQ_ORDERS"
          TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID" TOINSTANCE="mp_valid_2"
          TOFIELD="IN_ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="TIER_CODE" TOINSTANCE="mp_valid_2"
          TOFIELD="IN_TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="AMT" TOINSTANCE="mp_valid_2"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_valid_2" FROMFIELD="OUT_ORDER_ID"
          TOINSTANCE="FCT_VALID_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="mp_valid_2" FROMFIELD="OUT_TIER_CODE"
          TOINSTANCE="FCT_VALID_ORDERS" TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="mp_valid_2" FROMFIELD="OUT_NET_AMT" TOINSTANCE="FCT_VALID_ORDERS"
          TOFIELD="NET_AMT"/>
      </MAPPING>
      <WORKFLOW NAME="wf_rev">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_sum" MAPPINGNAME="m_tier_summary"/>
        <SESSION NAME="s_det" MAPPINGNAME="m_valid_detail"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_sum" TASKNAME="s_sum" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_det" TASKNAME="s_det" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_sum"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_det"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_SHARED_SOURCE_TABULAR_SEED = (
    "CREATE SCHEMA IF NOT EXISTS erp",
    "CREATE SCHEMA IF NOT EXISTS rev",
    "CREATE TABLE erp.src_orders (order_id INTEGER, tier_code VARCHAR, amt DECIMAL(12,2));",
    "INSERT INTO erp.src_orders VALUES "
    "(1, 'VIP', 100.00), (2, 'VIP', 200.00), (3, 'STD', 50.00), (4, 'VIP', -25.00);",
    "CREATE TABLE rev.dim_tier (tier_code VARCHAR, mult DECIMAL(6,2));",
    "INSERT INTO rev.dim_tier VALUES ('VIP', 0.90), ('STD', 1.00);",
)


def test_shared_source_tabular_mapplet_emits_int_mplt_model_and_executes(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _SHARED_SOURCE_TABULAR_MAPPLET_XML, tmp_path / "duckdb_run", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv

    mplt_model = dbt_dir / "models" / "intermediate" / "shared" / "int_mplt_valid_orders.sql"
    assert mplt_model.is_file()
    mplt_sql = mplt_model.read_text(encoding="utf-8")
    assert "ref('stg_erp__src_orders')" in mplt_sql
    assert "source('rev', 'dim_tier')" in mplt_sql
    assert "out_net_amt" in mplt_sql.lower()

    sum_sql = (dbt_dir / "models" / "marts" / "rev" / "fct_tier_summary.sql").read_text(
        encoding="utf-8"
    )
    det_sql = (dbt_dir / "models" / "marts" / "rev" / "fct_valid_orders.sql").read_text(
        encoding="utf-8"
    )
    assert "ref('int_mplt_valid_orders')" in sum_sql
    assert "ref('int_mplt_valid_orders')" in det_sql
    assert "sq_orders as (" not in sum_sql.lower()
    assert "sq_orders as (" not in det_sql.lower()

    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    assert shared_build.rows(
        "SELECT tier_code, CAST(total_net AS DOUBLE) "
        "FROM dbt_target.fct_tier_summary ORDER BY tier_code"
    ) == [
        ("STD", pytest.approx(50.0)),
        ("VIP", pytest.approx(270.0)),
    ]
    assert shared_build.rows(
        "SELECT order_id, tier_code, CAST(net_amt AS DOUBLE) "
        "FROM dbt_target.fct_valid_orders ORDER BY order_id"
    ) == [
        (1, "VIP", pytest.approx(90.0)),
        (2, "VIP", pytest.approx(180.0)),
        (3, "STD", pytest.approx(50.0)),
    ]

    dbt_ora, ir_ora, _, conv_ora = _convert_xml_e2e(
        _SHARED_SOURCE_TABULAR_MAPPLET_XML, tmp_path / "oracle_run", target_dialect="oracle"
    )
    assert conv_ora["status"] == "PASS", conv_ora
    _validate_both_gates(dbt_ora, ir_ora, "oracle")


_TABULAR_MACRO_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="LEDGER" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_SALES" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="SALE_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="SALE_NOTE" DATATYPE="string" PRECISION="30" SCALE="0"/>
        <SOURCEFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_REFUNDS" DATABASETYPE="Oracle" DBDNAME="ERP_DB">
        <SOURCEFIELD NAME="REFUND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="REASON" DATATYPE="string" PRECISION="30" SCALE="0"/>
        <SOURCEFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="FCT_SALES" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="SALE_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="SALE_NOTE" DATATYPE="string" PRECISION="30" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      <TARGET NAME="FCT_REFUNDS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="REFUND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="REASON" DATATYPE="string" PRECISION="30" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_Enrich_Txn">
        <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="IN_TIER" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="FIL_POS" TYPE="Filter">
          <TRANSFORMFIELD NAME="IN_TIER" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Filter Condition" VALUE="IN_AMT &gt; 0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="LKP_RATE" TYPE="Lookup Procedure">
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="LOOKUP/OUTPUT"/>
          <TRANSFORMFIELD NAME="RATE" DATATYPE="decimal" PRECISION="6" SCALE="2"
            PORTTYPE="LOOKUP/OUTPUT" DEFAULTVALUE="1.0"/>
          <TRANSFORMFIELD NAME="IN_TIER" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TABLEATTRIBUTE NAME="Lookup table name" VALUE="DIM_RATE"/>
          <TABLEATTRIBUTE NAME="Lookup condition" VALUE="TIER_CODE = IN_TIER"/>
          <TABLEATTRIBUTE NAME="Lookup policy on multiple match" VALUE="Use First Value"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="EXP_NET" TYPE="Expression">
          <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="RATE" DATATYPE="decimal" PRECISION="6" SCALE="2"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="OUTPUT" EXPRESSION="ROUND(IN_AMT * RATE, 2)"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_NET_AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
          TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="FIL_POS" TRANSFORMATION_NAME="FIL_POS" TRANSFORMATION_TYPE="Filter"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="LKP_RATE" TRANSFORMATION_NAME="LKP_RATE"
          TRANSFORMATION_TYPE="Lookup Procedure" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="EXP_NET" TRANSFORMATION_NAME="EXP_NET" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_TIER" TOINSTANCE="FIL_POS"
          TOFIELD="IN_TIER"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="FIL_POS" TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_TIER" TOINSTANCE="LKP_RATE"
          TOFIELD="IN_TIER"/>
        <CONNECTOR FROMINSTANCE="FIL_POS" FROMFIELD="IN_AMT" TOINSTANCE="EXP_NET"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="LKP_RATE" FROMFIELD="RATE" TOINSTANCE="EXP_NET" TOFIELD="RATE"/>
        <CONNECTOR FROMINSTANCE="EXP_NET" FROMFIELD="NET_AMT" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_NET_AMT"/>
      </MAPPLET>
      <MAPPING NAME="m_sales">
        <TRANSFORMATION NAME="SQ_SALES" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="SALE_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="SALE_NOTE" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_SALES" TRANSFORMATION_NAME="SRC_SALES"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_SALES" TRANSFORMATION_NAME="SQ_SALES"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_SALES"/>
        </INSTANCE>
        <INSTANCE NAME="mp_sales" TRANSFORMATION_NAME="mplt_Enrich_Txn"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="FCT_SALES" TRANSFORMATION_NAME="FCT_SALES"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="SALE_ID" TOINSTANCE="SQ_SALES"
          TOFIELD="SALE_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="SALE_NOTE" TOINSTANCE="SQ_SALES"
          TOFIELD="SALE_NOTE"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="TIER_CODE" TOINSTANCE="SQ_SALES"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SRC_SALES" FROMFIELD="AMT" TOINSTANCE="SQ_SALES" TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="TIER_CODE" TOINSTANCE="mp_sales"
          TOFIELD="IN_TIER"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="AMT" TOINSTANCE="mp_sales"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="SALE_ID" TOINSTANCE="FCT_SALES"
          TOFIELD="SALE_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_SALES" FROMFIELD="SALE_NOTE" TOINSTANCE="FCT_SALES"
          TOFIELD="SALE_NOTE"/>
        <CONNECTOR FROMINSTANCE="mp_sales" FROMFIELD="OUT_NET_AMT" TOINSTANCE="FCT_SALES"
          TOFIELD="NET_AMT"/>
      </MAPPING>
      <MAPPING NAME="m_refunds">
        <TRANSFORMATION NAME="SQ_REFUNDS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="REFUND_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="REASON" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="TIER_CODE" DATATYPE="string" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="12" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_REFUNDS" TRANSFORMATION_NAME="SRC_REFUNDS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_REFUNDS" TRANSFORMATION_NAME="SQ_REFUNDS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_REFUNDS"/>
        </INSTANCE>
        <INSTANCE NAME="mp_ref" TRANSFORMATION_NAME="mplt_Enrich_Txn"
          TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="FCT_REFUNDS" TRANSFORMATION_NAME="FCT_REFUNDS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_REFUNDS" FROMFIELD="REFUND_ID" TOINSTANCE="SQ_REFUNDS"
          TOFIELD="REFUND_ID"/>
        <CONNECTOR FROMINSTANCE="SRC_REFUNDS" FROMFIELD="REASON" TOINSTANCE="SQ_REFUNDS"
          TOFIELD="REASON"/>
        <CONNECTOR FROMINSTANCE="SRC_REFUNDS" FROMFIELD="TIER_CODE" TOINSTANCE="SQ_REFUNDS"
          TOFIELD="TIER_CODE"/>
        <CONNECTOR FROMINSTANCE="SRC_REFUNDS" FROMFIELD="AMT" TOINSTANCE="SQ_REFUNDS"
          TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_REFUNDS" FROMFIELD="TIER_CODE" TOINSTANCE="mp_ref"
          TOFIELD="IN_TIER"/>
        <CONNECTOR FROMINSTANCE="SQ_REFUNDS" FROMFIELD="AMT" TOINSTANCE="mp_ref"
          TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_REFUNDS" FROMFIELD="REFUND_ID" TOINSTANCE="FCT_REFUNDS"
          TOFIELD="REFUND_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_REFUNDS" FROMFIELD="REASON" TOINSTANCE="FCT_REFUNDS"
          TOFIELD="REASON"/>
        <CONNECTOR FROMINSTANCE="mp_ref" FROMFIELD="OUT_NET_AMT" TOINSTANCE="FCT_REFUNDS"
          TOFIELD="NET_AMT"/>
      </MAPPING>
      <WORKFLOW NAME="wf_ledger">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_sales" MAPPINGNAME="m_sales"/>
        <SESSION NAME="s_refunds" MAPPINGNAME="m_refunds"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_sales" TASKNAME="s_sales" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_refunds" TASKNAME="s_refunds" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_sales"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_refunds"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_TABULAR_MACRO_SEED = (
    "CREATE SCHEMA IF NOT EXISTS erp",
    "CREATE SCHEMA IF NOT EXISTS ledger",
    "CREATE TABLE erp.src_sales "
    "(sale_id INTEGER, sale_note VARCHAR, tier_code VARCHAR, amt DECIMAL(12,2));",
    "INSERT INTO erp.src_sales VALUES "
    "(1, 'online', 'VIP', 100.00), (2, 'void', 'VIP', 0.00), (3, 'store', 'NEW', 40.00);",
    "CREATE TABLE erp.src_refunds "
    "(refund_id INTEGER, reason VARCHAR, tier_code VARCHAR, amt DECIMAL(12,2));",
    "INSERT INTO erp.src_refunds VALUES "
    "(11, 'damaged', 'VIP', 20.00), (12, 'bad', 'STD', -5.00);",
    "CREATE TABLE ledger.dim_rate (tier_code VARCHAR, rate DECIMAL(6,2));",
    "INSERT INTO ledger.dim_rate VALUES ('VIP', 0.80);",
)


def test_tabular_macro_across_differing_sources_and_bypassed_cols_executes(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _TABULAR_MACRO_MAPPLET_XML, tmp_path / "duckdb_run", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv

    macro_path = dbt_dir / "macros" / "mapplets" / "mplt_enrich_txn.sql"
    assert macro_path.is_file()
    macro_text = macro_path.read_text(encoding="utf-8")
    assert "{% macro mplt_enrich_txn(" in macro_text
    assert "source('ledger', 'dim_rate')" in macro_text
    assert "passthrough_cols=[]" in macro_text

    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    assert shared_build.rows(
        "SELECT sale_id, sale_note, CAST(net_amt AS DOUBLE) "
        "FROM dbt_target.fct_sales ORDER BY sale_id"
    ) == [
        (1, "online", pytest.approx(80.0)),
        (3, "store", pytest.approx(40.0)),
    ]
    assert shared_build.rows(
        "SELECT refund_id, reason, CAST(net_amt AS DOUBLE) "
        "FROM dbt_target.fct_refunds ORDER BY refund_id"
    ) == [
        (11, "damaged", pytest.approx(16.0)),
    ]

    dbt_ora, ir_ora, _, conv_ora = _convert_xml_e2e(
        _TABULAR_MACRO_MAPPLET_XML, tmp_path / "oracle_run", target_dialect="oracle"
    )
    assert conv_ora["status"] == "PASS", conv_ora
    _validate_both_gates(dbt_ora, ir_ora, "oracle")


def test_cross_workflow_shared_mapplet_dedupes_in_batch_and_multi_wave(tmp_path: Path) -> None:
    xml_two_wfs = _EXPR_ONLY_SHARED_MAPPLET_XML.replace(
        """      <WORKFLOW NAME="wf_fin_shared">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_cust" MAPPINGNAME="m_load_customers"/>
        <SESSION NAME="s_vend" MAPPINGNAME="m_load_vendors"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_cust" TASKNAME="s_cust" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_vend" TASKNAME="s_vend" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_cust"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_vend"/>
      </WORKFLOW>""",
        """      <WORKFLOW NAME="wf_cust">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_cust" MAPPINGNAME="m_load_customers"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_cust" TASKNAME="s_cust" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_cust"/>
      </WORKFLOW>
      <WORKFLOW NAME="wf_vend">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_vend" MAPPINGNAME="m_load_vendors"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_vend" TASKNAME="s_vend" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_vend"/>
      </WORKFLOW>""",
    )
    dbt_dir, ir_dir, prop_dir, conv = _convert_xml_e2e(
        xml_two_wfs, tmp_path / "batch", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv
    assert not [d for d in conv.get("diagnostics", []) if d["code"] == "INF-GEN-021"]
    macro_file = dbt_dir / "macros" / "mapplets" / "mplt_clean_money.sql"
    assert macro_file.is_file()
    assert "wf_cust,wf_vend" in macro_file.read_text(encoding="utf-8").splitlines()[0]
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    wave_dbt = tmp_path / "wave_dbt"
    wave_db = tmp_path / "wave.db"
    prop_by_wf = {
        (yaml.safe_load(p.read_text(encoding="utf-8")) or {}).get("workflow_name"): p
        for p in sorted(prop_dir.glob("*.yml"))
    }
    rc1, c1 = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_by_wf["wf_cust"]),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(wave_dbt),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--state-db",
            str(wave_db),
            "--format",
            "json",
        ]
    )
    assert rc1 == 0 and c1["status"] == "PASS", c1
    rc2, c2 = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_by_wf["wf_vend"]),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(wave_dbt),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--state-db",
            str(wave_db),
            "--format",
            "json",
        ]
    )
    assert rc2 == 0 and c2["status"] == "PASS", c2
    assert not [
        d for d in c2.get("diagnostics", [])
        if d["code"] == "INF-GEN-001" and d["severity"] != "INFO"
    ]
    wave_macro = (wave_dbt / "macros" / "mapplets" / "mplt_clean_money.sql").read_text(
        encoding="utf-8"
    )
    assert "wf_cust,wf_vend" in wave_macro.splitlines()[0]
    _validate_both_gates(wave_dbt, ir_dir, "duckdb")


def test_single_mapping_mapplets_inline_cleanly_without_shared_artifacts(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="SINGLE" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_ITEMS" DATABASETYPE="Oracle" DBDNAME="INV_DB">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="A" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="B" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_ITEMS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0" KEYTYPE="PRIMARY KEY"
          NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="A_PLUS" DATATYPE="integer" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="B_PLUS" DATATYPE="integer" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_inc">
        <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="IN_VAL" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_inc" TYPE="Expression">
          <TRANSFORMFIELD NAME="IN_VAL" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="OUTPUT" EXPRESSION="IN_VAL + 10"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
          TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="exp_inc" TRANSFORMATION_NAME="exp_inc" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_VAL" TOINSTANCE="exp_inc" TOFIELD="IN_VAL"/>
        <CONNECTOR FROMINSTANCE="exp_inc" FROMFIELD="OUT_VAL" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_VAL"/>
      </MAPPLET>
      <MAPPING NAME="m_single_only">
        <TRANSFORMATION NAME="SQ_ITEMS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="A" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="B" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_ITEMS" TRANSFORMATION_NAME="SRC_ITEMS"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ITEMS" TRANSFORMATION_NAME="SQ_ITEMS"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_ITEMS"/>
        </INSTANCE>
        <!-- Instantiated twice inside ONE mapping -> still single-mapping, so inlined -->
        <INSTANCE NAME="mp1" TRANSFORMATION_NAME="mplt_inc" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET"/>
        <INSTANCE NAME="mp2" TRANSFORMATION_NAME="mplt_inc" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET"/>
        <INSTANCE NAME="TGT_ITEMS" TRANSFORMATION_NAME="TGT_ITEMS"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_ITEMS" FROMFIELD="ID" TOINSTANCE="SQ_ITEMS" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SRC_ITEMS" FROMFIELD="A" TOINSTANCE="SQ_ITEMS" TOFIELD="A"/>
        <CONNECTOR FROMINSTANCE="SRC_ITEMS" FROMFIELD="B" TOINSTANCE="SQ_ITEMS" TOFIELD="B"/>
        <CONNECTOR FROMINSTANCE="SQ_ITEMS" FROMFIELD="A" TOINSTANCE="mp1" TOFIELD="IN_VAL"/>
        <CONNECTOR FROMINSTANCE="SQ_ITEMS" FROMFIELD="B" TOINSTANCE="mp2" TOFIELD="IN_VAL"/>
        <CONNECTOR FROMINSTANCE="SQ_ITEMS" FROMFIELD="ID" TOINSTANCE="TGT_ITEMS" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="mp1" FROMFIELD="OUT_VAL" TOINSTANCE="TGT_ITEMS"
          TOFIELD="A_PLUS"/>
        <CONNECTOR FROMINSTANCE="mp2" FROMFIELD="OUT_VAL" TOINSTANCE="TGT_ITEMS"
          TOFIELD="B_PLUS"/>
      </MAPPING>
      <WORKFLOW NAME="wf_single">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_single" MAPPINGNAME="m_single_only"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_single" TASKNAME="s_single" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_single"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(xml, tmp_path / "run", target_dialect="duckdb")
    assert conv["status"] == "PASS", conv
    assert not (dbt_dir / "macros").exists()
    assert not list(dbt_dir.rglob("*int_mplt*"))
    mart_sql = (dbt_dir / "models" / "marts" / "single" / "tgt_items.sql").read_text(
        encoding="utf-8"
    )
    assert "mp1__exp_inc" in mart_sql
    assert "mp2__exp_inc" in mart_sql
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")


def _two_caller_xml_with_mapplet_body(
    mapplet_xml: str, *, extra_m1_target_bypass: bool = False
) -> str:
    bypass_port = (
        '<TARGETFIELD NAME="BYPASS_COL" DATATYPE="string" PRECISION="20" '
        'SCALE="0" NULLABLE="NULL"/>'
        if extra_m1_target_bypass
        else ""
    )
    bypass_conn = (
        '<CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="NAME" TOINSTANCE="TGT_A" TOFIELD="BYPASS_COL"/>'
        if extra_m1_target_bypass
        else ""
    )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="BAD" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="DB1">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="NAME" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <SOURCE NAME="SRC_B" DATABASETYPE="Oracle" DBDNAME="DB2">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="NAME" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TGT_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="OUT_ID" DATATYPE="integer" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="OUT_VAL" DATATYPE="decimal" PRECISION="10" SCALE="2" NULLABLE="NULL"/>
        {bypass_port}
      </TARGET>
      <TARGET NAME="TGT_B" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="OUT_ID" DATATYPE="integer" PRECISION="10" SCALE="0" NULLABLE="NULL"/>
        <TARGETFIELD NAME="OUT_VAL" DATATYPE="decimal" PRECISION="10" SCALE="2" NULLABLE="NULL"/>
      </TARGET>
      {mapplet_xml}
      <MAPPING NAME="m_a">
        <TRANSFORMATION NAME="SQ_A" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="NAME" DATATYPE="string" PRECISION="20" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A" TRANSFORMATION_TYPE="Source Definition"
          TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_A" TRANSFORMATION_NAME="SQ_A" TRANSFORMATION_TYPE="Source Qualifier"
          TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
        </INSTANCE>
        <INSTANCE NAME="mp_a" TRANSFORMATION_NAME="mplt_bad" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="TGT_A" TRANSFORMATION_NAME="TGT_A" TRANSFORMATION_TYPE="Target Definition"
          TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_A" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="NAME" TOINSTANCE="SQ_A" TOFIELD="NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="AMT" TOINSTANCE="SQ_A" TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="ID" TOINSTANCE="mp_a" TOFIELD="IN_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="AMT" TOINSTANCE="mp_a" TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_a" FROMFIELD="OUT_ID" TOINSTANCE="TGT_A" TOFIELD="OUT_ID"/>
        <CONNECTOR FROMINSTANCE="mp_a" FROMFIELD="OUT_VAL" TOINSTANCE="TGT_A" TOFIELD="OUT_VAL"/>
        {bypass_conn}
      </MAPPING>
      <MAPPING NAME="m_b">
        <TRANSFORMATION NAME="SQ_B" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="NAME" DATATYPE="string" PRECISION="20" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_B" TRANSFORMATION_NAME="SRC_B" TRANSFORMATION_TYPE="Source Definition"
          TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_B" TRANSFORMATION_NAME="SQ_B" TRANSFORMATION_TYPE="Source Qualifier"
          TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_B"/>
        </INSTANCE>
        <INSTANCE NAME="mp_b" TRANSFORMATION_NAME="mplt_bad" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET" REUSABLE="YES"/>
        <INSTANCE NAME="TGT_B" TRANSFORMATION_NAME="TGT_B" TRANSFORMATION_TYPE="Target Definition"
          TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_B" FROMFIELD="ID" TOINSTANCE="SQ_B" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SRC_B" FROMFIELD="NAME" TOINSTANCE="SQ_B" TOFIELD="NAME"/>
        <CONNECTOR FROMINSTANCE="SRC_B" FROMFIELD="AMT" TOINSTANCE="SQ_B" TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_B" FROMFIELD="ID" TOINSTANCE="mp_b" TOFIELD="IN_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_B" FROMFIELD="AMT" TOINSTANCE="mp_b" TOFIELD="IN_AMT"/>
        <CONNECTOR FROMINSTANCE="mp_b" FROMFIELD="OUT_ID" TOINSTANCE="TGT_B" TOFIELD="OUT_ID"/>
        <CONNECTOR FROMINSTANCE="mp_b" FROMFIELD="OUT_VAL" TOINSTANCE="TGT_B" TOFIELD="OUT_VAL"/>
      </MAPPING>
      <WORKFLOW NAME="wf_bad">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_a" MAPPINGNAME="m_a"/>
        <SESSION NAME="s_b" MAPPINGNAME="m_b"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_a" TASKNAME="s_a" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_b" TASKNAME="s_b" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_a"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_b"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


@pytest.mark.parametrize(
    ("case_name", "mapplet_xml", "expected_substr"),
    [
        (
            "missing_mapplet_ir",
            "",
            "missing from the ir corpus",
        ),
        (
            "normalizer_inside_mapplet",
            """<MAPPLET NAME="mplt_bad">
              <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="nrm_1" TYPE="Normalizer">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="INPUT/OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
                TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="nrm_1" TRANSFORMATION_NAME="nrm_1" TRANSFORMATION_TYPE="Normalizer"
                TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="nrm_1"
                TOFIELD="IN_ID"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="nrm_1"
                TOFIELD="IN_AMT"/>
              <CONNECTOR FROMINSTANCE="nrm_1" FROMFIELD="IN_ID" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_ID"/>
              <CONNECTOR FROMINSTANCE="nrm_1" FROMFIELD="IN_AMT" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_VAL"/>
            </MAPPLET>""",
            "unsupported transformation normalizer",
        ),
        (
            "sequence_inside_mapplet",
            """<MAPPLET NAME="mplt_bad">
              <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="seq_1" TYPE="Sequence">
                <TRANSFORMFIELD NAME="NEXTVAL" DATATYPE="bigint" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
                TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="seq_1" TRANSFORMATION_NAME="seq_1" TRANSFORMATION_TYPE="Sequence"
                TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <CONNECTOR FROMINSTANCE="seq_1" FROMFIELD="NEXTVAL" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_ID"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_VAL"/>
            </MAPPLET>""",
            "sequence generator",
        ),
        (
            "stateful_local_var_inside_mapplet",
            """<MAPPLET NAME="mplt_bad">
              <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="exp_state" TYPE="Expression">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="v_DIFF" DATATYPE="decimal" PORTTYPE="LOCAL VARIABLE"
                  EXPRESSION="IN_AMT - v_PREV"/>
                <TRANSFORMFIELD NAME="v_PREV" DATATYPE="decimal" PORTTYPE="LOCAL VARIABLE"
                  EXPRESSION="IN_AMT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="OUTPUT"
                  EXPRESSION="v_DIFF"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
                TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="exp_state" TRANSFORMATION_NAME="exp_state"
                TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="exp_state"
                TOFIELD="IN_ID"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="exp_state"
                TOFIELD="IN_AMT"/>
              <CONNECTOR FROMINSTANCE="exp_state" FROMFIELD="IN_ID" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_ID"/>
              <CONNECTOR FROMINSTANCE="exp_state" FROMFIELD="OUT_VAL" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_VAL"/>
            </MAPPLET>""",
            "keeps state across rows",
        ),
        (
            "multiple_output_transformations",
            """<MAPPLET NAME="mplt_bad">
              <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUT_1" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUT_2" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
                TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUT_1" TRANSFORMATION_NAME="OUT_1"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUT_2" TRANSFORMATION_NAME="OUT_2"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="OUT_1"
                TOFIELD="OUT_ID"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="OUT_2"
                TOFIELD="OUT_VAL"/>
            </MAPPLET>""",
            "output transformations",
        ),
        (
            "active_error_call_inside_mapplet",
            """<MAPPLET NAME="mplt_bad">
              <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="exp_err" TYPE="Expression">
                <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
                <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="OUTPUT"
                  EXPRESSION="IIF(IN_AMT &lt; 0, ERROR('negative'), IN_AMT)"/>
              </TRANSFORMATION>
              <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
                <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
                <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
              </TRANSFORMATION>
              <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
                TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="exp_err" TRANSFORMATION_NAME="exp_err"
                TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
              <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
                TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="exp_err"
                TOFIELD="IN_ID"/>
              <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="exp_err"
                TOFIELD="IN_AMT"/>
              <CONNECTOR FROMINSTANCE="exp_err" FROMFIELD="IN_ID" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_ID"/>
              <CONNECTOR FROMINSTANCE="exp_err" FROMFIELD="OUT_VAL" TOINSTANCE="OUTPUT"
                TOFIELD="OUT_VAL"/>
            </MAPPLET>""",
            "error(",
        ),
    ],
)
def test_unsupported_mapplet_constructs_fail_closed_with_inf_gen_006(
    tmp_path: Path,
    case_name: str,
    mapplet_xml: str,
    expected_substr: str,
) -> None:
    xml = _two_caller_xml_with_mapplet_body(mapplet_xml)
    _, _, _, conv = _convert_xml_e2e(
        xml, tmp_path / case_name, target_dialect="duckdb", expect_rc=None
    )
    assert conv["status"] == "FAIL", conv
    gen006 = [
        d for d in conv.get("diagnostics", [])
        if d["code"] == "INF-GEN-006" and d["severity"] == "ERROR"
    ]
    assert gen006, conv
    assert any(expected_substr in d["message"].lower() for d in gen006), gen006
    statuses = {c["artifact_id"]: c["status"] for c in conv.get("conversions", [])}
    assert statuses.get("BAD/m_a") == "PARTIAL", statuses
    assert statuses.get("BAD/m_b") == "PARTIAL", statuses


def test_bypassed_columns_around_aggregator_mapplet_fail_closed(tmp_path: Path) -> None:
    agg_mapplet = """<MAPPLET NAME="mplt_bad">
      <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
        <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
        <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"/>
      </TRANSFORMATION>
      <TRANSFORMATION NAME="agg_sum" TYPE="Aggregator">
        <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"
          EXPRESSIONTYPE="GROUPBY"/>
        <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PORTTYPE="INPUT"/>
        <TRANSFORMFIELD NAME="SUM_AMT" DATATYPE="decimal" PORTTYPE="OUTPUT"
          EXPRESSION="SUM(IN_AMT)"/>
      </TRANSFORMATION>
      <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
        <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
        <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PORTTYPE="INPUT"/>
      </TRANSFORMATION>
      <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
        TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
      <INSTANCE NAME="agg_sum" TRANSFORMATION_NAME="agg_sum" TRANSFORMATION_TYPE="Aggregator"
        TYPE="TRANSFORMATION"/>
      <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
        TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
      <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="agg_sum" TOFIELD="IN_ID"/>
      <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="agg_sum" TOFIELD="IN_AMT"/>
      <CONNECTOR FROMINSTANCE="agg_sum" FROMFIELD="IN_ID" TOINSTANCE="OUTPUT" TOFIELD="OUT_ID"/>
      <CONNECTOR FROMINSTANCE="agg_sum" FROMFIELD="SUM_AMT" TOINSTANCE="OUTPUT"
        TOFIELD="OUT_VAL"/>
    </MAPPLET>"""
    xml = _two_caller_xml_with_mapplet_body(agg_mapplet, extra_m1_target_bypass=True)
    _, _, _, conv = _convert_xml_e2e(
        xml, tmp_path / "agg_bypass", target_dialect="duckdb", expect_rc=None
    )
    assert conv["status"] == "FAIL", conv
    gen006 = [d for d in conv.get("diagnostics", []) if d["code"] == "INF-GEN-006"]
    assert any("grain-changing" in d["message"].lower() for d in gen006), gen006
    statuses = {c["artifact_id"]: c["status"] for c in conv.get("conversions", [])}
    assert statuses["BAD/m_a"] == "PARTIAL"
    assert statuses["BAD/m_b"] == "CONVERTED"


def test_forced_intermediate_layer_on_differing_source_mapplet_fails_closed(
    tmp_path: Path,
) -> None:
    def _force_intermediate(prop_dir: Path) -> None:
        for pf in sorted(prop_dir.glob("*.yml")):
            data = yaml.safe_load(pf.read_text(encoding="utf-8"))
            for m in data["models"]:
                if m["model_name"] == "mplt_clean_money":
                    m["model_name"] = "int_mplt_clean_money"
                    m["layer"] = "intermediate"
                    m["relative_path"] = "models/intermediate/shared/int_mplt_clean_money.sql"
                    m["upstream_refs"] = ["stg_crm__src_customers"]
            pf.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")

    _, _, _, conv = _convert_xml_e2e(
        _EXPR_ONLY_SHARED_MAPPLET_XML,
        tmp_path / "forced_int",
        target_dialect="duckdb",
        expect_rc=None,
        mutate_proposals=_force_intermediate,
    )
    assert conv["status"] == "FAIL", conv
    gen006 = [d for d in conv.get("diagnostics", []) if d["code"] == "INF-GEN-006"]
    assert gen006, conv


def test_caller_typeflow_mismatch_into_mapplet_input_blocks_with_inf_gen_006(
    tmp_path: Path,
) -> None:
    bad_type_xml = _EXPR_ONLY_SHARED_MAPPLET_XML.replace(
        'NAME="RAW_BAL" DATATYPE="decimal"',
        'NAME="RAW_BAL" DATATYPE="string"',
    )
    _, _, _, conv = _convert_xml_e2e(
        bad_type_xml, tmp_path / "bad_type", target_dialect="duckdb", expect_rc=None
    )
    assert conv["status"] == "FAIL", conv
    gen006 = [
        d for d in conv.get("diagnostics", [])
        if d["code"] == "INF-GEN-006" and d["artifact"] == "FIN/m_load_customers"
    ]
    assert gen006, conv


def test_handcrafted_int_mplt_without_mapplet_ir_never_emits_plain_select_star() -> None:
    mapping = MappingIR(
        source_file="missing.xml",
        source_sha256="a" * 64,
        folder_name="F",
        mapping_name="m_missing",
        reused_mapplets=["mplt_ghost"],
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT")],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="TGT", to_field="ID")
        ],
    )
    prop = HierarchyProposal(
        proposal_id="prop_ghost",
        workflow_name="wf_ghost",
        folder_name="F",
        approval_status="APPROVED",
        models=[
            ProposedModel(
                model_name="int_mplt_ghost",
                layer="intermediate",
                relative_path=Path("models/intermediate/shared/int_mplt_ghost.sql"),
                materialization="ephemeral",
                source_mapping="m_missing",
                upstream_refs=["stg_f__src"],
                tags=["wf_ghost", "shared_mapplet"],
            ),
            ProposedModel(
                model_name="tgt",
                layer="marts",
                relative_path=Path("models/marts/f/tgt.sql"),
                materialization="table",
                source_mapping="m_missing",
                target_instance="TGT",
            ),
        ],
    )
    res = DeterministicConversionEngine().convert(mapping, prop, "duckdb", ProjectConfig())
    assert res.status == "PARTIAL"
    assert any(d.code == "INF-GEN-006" for d in res.diagnostics)
    ghost_file = next(f for f in res.files if f.relative_path.name == "int_mplt_ghost.sql")
    assert "TODO(inf2dbt)" in ghost_file.content
    sql_lines = "\n".join(
        ln for ln in ghost_file.content.splitlines() if not ln.strip().startswith("--")
    )
    assert "select *" not in sql_lines.lower()
    assert "where 1 = 0" in sql_lines.lower()


def test_real_hhs_cpm_shared_mapplet_converts_to_macro_without_mapplet_inf_gen_006(
    corpus_conversion: CorpusConversion,
    tmp_path: Path,
) -> None:
    run = corpus_conversion.fixtures["hhs_cpm.xml"]
    assert run.ingest_rc == 0
    assert run.has_proposals
    _, conv = run.convert["duckdb"]
    dbt_dir = tmp_path / "dbt_duckdb"
    shutil.copytree(run.dbt_dir("duckdb"), dbt_dir, symlinks=True)

    macro_file = dbt_dir / "macros" / "mapplets" / "mplt_convert_num_to_prec7.sql"
    assert macro_file.is_file()
    assert not list((dbt_dir / "models").rglob("*mplt*.sql"))

    mplt_errors = [
        d
        for d in conv.get("diagnostics", [])
        if d["code"] == "INF-GEN-006"
        and ("mapplet" in d["message"].lower() or "mplt_" in str(d.get("node", "")).lower())
    ]
    assert mplt_errors == [], mplt_errors

    rep = validate_project_directory(dbt_dir, target_dialect="duckdb", schema_freeze=False)
    allowlist_or_syntax = [
        d for d in rep.diagnostics if d.code in ("INF-VAL-003", "INF-VAL-005")
    ]
    assert allowlist_or_syntax == [], allowlist_or_syntax

    dbt_exe = find_dbt_executable(None)
    assert dbt_exe is not None, "dbt-core v1 executable must be installed (no skips allowed)"
    compile_res = run_dbt_compile(
        dbt_dir=dbt_dir,
        dbt_executable=dbt_exe,
        offline_stubs=True,
    )
    macro_compile_errs = [
        d for d in compile_res.diagnostics if "mplt_convert_num_to_prec7" in d.message.lower()
    ]
    assert macro_compile_errs == [], macro_compile_errs


_SOLO_SOURCE_MAPPLET_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="SOLO" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_REF" DATABASETYPE="Oracle" DBDNAME="REF_DB">
        <SOURCEFIELD NAME="K" DATATYPE="integer" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="LABEL" DATATYPE="string" PRECISION="30" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_SOLO" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="K" DATATYPE="integer" PRECISION="10" SCALE="0" KEYTYPE="PRIMARY KEY"
          NULLABLE="NOTNULL"/>
        <TARGETFIELD NAME="LABEL" DATATYPE="string" PRECISION="30" SCALE="0" NULLABLE="NULL"/>
      </TARGET>
      <MAPPLET NAME="mplt_solo_src">
        <TRANSFORMATION NAME="SQ_REF" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="K" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="LABEL" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="EXP_UP" TYPE="Expression">
          <TRANSFORMFIELD NAME="K" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="LABEL" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_LABEL" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="OUTPUT" EXPRESSION="UPPER(LABEL)"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_K" DATATYPE="integer" PRECISION="10" SCALE="0"
            PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_LABEL" DATATYPE="string" PRECISION="30" SCALE="0"
            PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_REF" TRANSFORMATION_NAME="SRC_REF"
          TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="REF_DB"/>
        <INSTANCE NAME="SQ_REF" TRANSFORMATION_NAME="SQ_REF"
          TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_REF"/>
        </INSTANCE>
        <INSTANCE NAME="EXP_UP" TRANSFORMATION_NAME="EXP_UP" TRANSFORMATION_TYPE="Expression"
          TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
          TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="SRC_REF" FROMFIELD="K" TOINSTANCE="SQ_REF" TOFIELD="K"/>
        <CONNECTOR FROMINSTANCE="SRC_REF" FROMFIELD="LABEL" TOINSTANCE="SQ_REF" TOFIELD="LABEL"/>
        <CONNECTOR FROMINSTANCE="SQ_REF" FROMFIELD="K" TOINSTANCE="EXP_UP" TOFIELD="K"/>
        <CONNECTOR FROMINSTANCE="SQ_REF" FROMFIELD="LABEL" TOINSTANCE="EXP_UP" TOFIELD="LABEL"/>
        <CONNECTOR FROMINSTANCE="EXP_UP" FROMFIELD="K" TOINSTANCE="OUTPUT" TOFIELD="OUT_K"/>
        <CONNECTOR FROMINSTANCE="EXP_UP" FROMFIELD="OUT_LABEL" TOINSTANCE="OUTPUT"
          TOFIELD="OUT_LABEL"/>
      </MAPPLET>
      <MAPPING NAME="m_solo">
        <INSTANCE NAME="mp_solo" TRANSFORMATION_NAME="mplt_solo_src" TRANSFORMATION_TYPE="Mapplet"
          TYPE="MAPPLET"/>
        <INSTANCE NAME="TGT_SOLO" TRANSFORMATION_NAME="TGT_SOLO"
          TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="mp_solo" FROMFIELD="OUT_K" TOINSTANCE="TGT_SOLO" TOFIELD="K"/>
        <CONNECTOR FROMINSTANCE="mp_solo" FROMFIELD="OUT_LABEL" TOINSTANCE="TGT_SOLO"
          TOFIELD="LABEL"/>
      </MAPPING>
      <WORKFLOW NAME="wf_solo">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_solo" MAPPINGNAME="m_solo"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_solo" TASKNAME="s_solo" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_solo"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""

_SOLO_SEED = (
    "CREATE SCHEMA IF NOT EXISTS ref",
    "CREATE TABLE ref.src_ref (k INTEGER, label VARCHAR);",
    "INSERT INTO ref.src_ref VALUES (1, 'hello');",
)


def test_single_use_source_bearing_mapplet_inlines_and_executes_in_duckdb(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    xml = _SOLO_SOURCE_MAPPLET_XML
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(xml, tmp_path / "run", target_dialect="duckdb")
    assert conv["status"] == "PASS", conv
    assert not list(dbt_dir.rglob("*int_mplt*"))
    assert not (dbt_dir / "macros").exists()
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    assert shared_build.rows("SELECT k, label FROM dbt_target.tgt_solo") == [(1, "HELLO")]


def test_cross_workflow_source_mapplet_merges_int_mplt_model_tags(tmp_path: Path) -> None:
    xml_two_wfs = _SOURCE_BEARING_MAPPLET_XML.replace(
        """      <WORKFLOW NAME="wf_sales">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_orders" MAPPINGNAME="m_orders"/>
        <SESSION NAME="s_invoices" MAPPINGNAME="m_invoices"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_orders" TASKNAME="s_orders" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_invoices" TASKNAME="s_invoices" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_orders"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_invoices"/>
      </WORKFLOW>""",
        """      <WORKFLOW NAME="wf_ord">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_orders" MAPPINGNAME="m_orders"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_orders" TASKNAME="s_orders" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_orders"/>
      </WORKFLOW>
      <WORKFLOW NAME="wf_inv">
        <TASK NAME="Start" TYPE="Start"/>
        <SESSION NAME="s_invoices" MAPPINGNAME="m_invoices"/>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_invoices" TASKNAME="s_invoices" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_invoices"/>
      </WORKFLOW>""",
    )
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        xml_two_wfs, tmp_path / "batch_src", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv
    assert not [d for d in conv.get("diagnostics", []) if d["code"] == "INF-GEN-021"]
    mplt_sql = (
        dbt_dir / "models" / "intermediate" / "shared" / "int_mplt_active_customers.sql"
    ).read_text(encoding="utf-8")
    assert '"shared_mapplet"' in mplt_sql
    assert '"wf_inv"' in mplt_sql
    assert '"wf_ord"' in mplt_sql
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")


_AGG_TABULAR_MACRO_MAPPLET = """<MAPPLET NAME="mplt_bad">
      <TRANSFORMATION NAME="INPUT" TYPE="Input Transformation">
        <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="OUTPUT"/>
        <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
          PORTTYPE="OUTPUT"/>
      </TRANSFORMATION>
      <TRANSFORMATION NAME="agg_sum" TYPE="Aggregator">
        <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT/OUTPUT" EXPRESSIONTYPE="GROUPBY"/>
        <TRANSFORMFIELD NAME="IN_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
          PORTTYPE="INPUT"/>
        <TRANSFORMFIELD NAME="SUM_AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
          PORTTYPE="OUTPUT" EXPRESSION="SUM(IN_AMT)"/>
      </TRANSFORMATION>
      <TRANSFORMATION NAME="OUTPUT" TYPE="Output Transformation">
        <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
          PORTTYPE="INPUT"/>
        <TRANSFORMFIELD NAME="OUT_VAL" DATATYPE="decimal" PRECISION="10" SCALE="2"
          PORTTYPE="INPUT"/>
      </TRANSFORMATION>
      <INSTANCE NAME="INPUT" TRANSFORMATION_NAME="INPUT"
        TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
      <INSTANCE NAME="agg_sum" TRANSFORMATION_NAME="agg_sum" TRANSFORMATION_TYPE="Aggregator"
        TYPE="TRANSFORMATION"/>
      <INSTANCE NAME="OUTPUT" TRANSFORMATION_NAME="OUTPUT"
        TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
      <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_ID" TOINSTANCE="agg_sum" TOFIELD="IN_ID"/>
      <CONNECTOR FROMINSTANCE="INPUT" FROMFIELD="IN_AMT" TOINSTANCE="agg_sum" TOFIELD="IN_AMT"/>
      <CONNECTOR FROMINSTANCE="agg_sum" FROMFIELD="IN_ID" TOINSTANCE="OUTPUT" TOFIELD="OUT_ID"/>
      <CONNECTOR FROMINSTANCE="agg_sum" FROMFIELD="SUM_AMT" TOINSTANCE="OUTPUT"
        TOFIELD="OUT_VAL"/>
    </MAPPLET>"""
_AGG_TABULAR_MACRO_XML = _two_caller_xml_with_mapplet_body(
    _AGG_TABULAR_MACRO_MAPPLET, extra_m1_target_bypass=False
)
_AGG_TABULAR_MACRO_SEED = (
    "CREATE SCHEMA IF NOT EXISTS db1",
    "CREATE SCHEMA IF NOT EXISTS db2",
    "CREATE TABLE db1.src_a (id INTEGER, name VARCHAR, amt DECIMAL(10,2));",
    "INSERT INTO db1.src_a VALUES (1, 'x', 10.00), (1, 'y', 25.50), (2, 'z', 5.00);",
    "CREATE TABLE db2.src_b (id INTEGER, name VARCHAR, amt DECIMAL(10,2));",
    "INSERT INTO db2.src_b VALUES (9, 'p', 100.00), (9, 'q', 20.00);",
)


def test_aggregator_tabular_macro_without_bypass_executes_in_duckdb(
    tmp_path: Path, shared_build: _SharedBuild
) -> None:
    dbt_dir, ir_dir, _, conv = _convert_xml_e2e(
        _AGG_TABULAR_MACRO_XML, tmp_path / "agg_ok", target_dialect="duckdb"
    )
    assert conv["status"] == "PASS", conv
    macro_file = dbt_dir / "macros" / "mapplets" / "mplt_bad.sql"
    assert macro_file.is_file()
    assert "passthrough_cols" not in macro_file.read_text(encoding="utf-8")
    _validate_both_gates(dbt_dir, ir_dir, "duckdb")

    shared_build.assert_ran_project_of(dbt_dir)
    assert shared_build.rows(
        "SELECT out_id, CAST(out_val AS DOUBLE) FROM dbt_target.tgt_a ORDER BY out_id"
    ) == [(1, pytest.approx(35.5)), (2, pytest.approx(5.0))]
    assert shared_build.rows(
        "SELECT out_id, CAST(out_val AS DOUBLE) FROM dbt_target.tgt_b ORDER BY out_id"
    ) == [(9, pytest.approx(120.0))]
