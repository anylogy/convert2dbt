from __future__ import annotations

import csv
import functools
import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from oracle_harness import (
    assert_oracle_type_matches,
    describe_and_fetch_oracle,
    format_oracle_cell,
    oracle_parity_session,
    query_oracle_sysdate,
    recreate_oracle_table,
    resolve_oracle_config,
    run_dbt_build_oracle,
)
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.reconcile.query_builder import TableReconcileSpec
from inf2dbt.reconcile.runner import DbApiExecutor, ReconcileSuiteConfig, run_reconciliation
from inf2dbt.validate.dbt_validator import find_dbt_executable

REPO_ROOT = Path(__file__).resolve().parents[5]
INFA_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "informatica"
SAMPLE_DATA = INFA_FIXTURES / "sample_data"
EXPECTED_DIR = SAMPLE_DATA / "expected"
PAR_FILE = SAMPLE_DATA / "infa_fixtures.par"

ENGINES = ("duckdb", "oracle")

DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
}


class DbtBuildError(AssertionError):
    """Raised when `dbt build` exits non-zero on converted models."""


@functools.lru_cache(maxsize=1)
def _require_dbt_v1() -> str:
    exe = find_dbt_executable(None)
    assert exe is not None, "dbt-core v1 executable must be installed (no skips allowed)"
    proc = subprocess.run(
        [exe, "--version"],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    assert proc.returncode == 0 and "installed: 1." in output, (
        f"Expected dbt-core 1.x, got rc={proc.returncode}:\n{output}"
    )
    return exe


def _approve_proposals(proposals_dir: Path) -> None:
    for prop_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(prop_file)


def _convert_workflow(
    xml_path: Path,
    workflow: str,
    work_dir: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    target_dialect: str = "duckdb",
    allow_partial_workflow: bool = False,
) -> Path:
    ir_dir = work_dir / "ir"
    proposals_dir = work_dir / "proposals"
    dbt_dir = work_dir / "dbt_proj"
    state_db = work_dir / "state.db"

    rc_ingest = main(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--params",
            str(PAR_FILE),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_ingest == 0, capsys.readouterr()
    capsys.readouterr()

    rc_propose = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--workflow",
            workflow,
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_propose == 0, capsys.readouterr()
    capsys.readouterr()

    _approve_proposals(proposals_dir)

    rc_convert = main(
        [
            "convert",
            "--proposal",
            str(proposals_dir),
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
    out = capsys.readouterr()
    if not allow_partial_workflow:
        assert rc_convert == 0, f"convert failed (rc={rc_convert}):\n{out.out}\n{out.err}"
    return dbt_dir


def _run_dbt_build(
    dbt_dir: Path,
    duckdb_path: Path,
    profiles_dir: Path,
    *,
    select: str | None = None,
) -> None:
    dbt_exe = _require_dbt_v1()
    profiles_dir.mkdir(parents=True, exist_ok=True)
    proj = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    profile_name = proj["profile"]
    (profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                profile_name: {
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

    build_cmd = [
        dbt_exe,
        "build",
        "--project-dir",
        str(dbt_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    if select:
        build_cmd.extend(["--select", select])
    build = subprocess.run(
        build_cmd,
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    if build.returncode != 0:
        raise DbtBuildError(f"dbt build failed (rc={build.returncode}):\n{build.stdout}")


def _format_cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def _assert_dynamic_column(
    idx: int,
    col: str,
    rule: str,
    actual_map: dict[str, Any],
    *,
    run_window: tuple[datetime, datetime] | None,
    assume_utc: bool,
) -> None:
    if rule == "utc_run_timestamp":
        val = actual_map[col]
        assert isinstance(val, datetime), f"row {idx} {col} not datetime: {val!r}"
        if run_window is not None:
            start_dt, end_dt = run_window
            val_cmp = val.replace(tzinfo=UTC) if assume_utc else val.replace(tzinfo=None)
            start_cmp = start_dt if assume_utc else start_dt.replace(tzinfo=None)
            end_cmp = end_dt if assume_utc else end_dt.replace(tzinfo=None)
            assert start_cmp - timedelta(seconds=5) <= val_cmp <= end_cmp + timedelta(seconds=5), (
                f"row {idx} {col} {val_cmp} outside run window [{start_cmp}, {end_cmp}]"
            )
        return
    if rule == "days_between_dated_hired_and_created_ts":
        dated_hired = actual_map["dated_hired"]
        created_ts = actual_map["created_ts"]
        assert isinstance(dated_hired, datetime) and isinstance(created_ts, datetime)
        delta_days = Decimal(str((created_ts - dated_hired).total_seconds())) / Decimal("86400")
        expected_days = int(delta_days.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        actual_days = int(actual_map[col])
        assert actual_days == expected_days, (
            f"row {idx} {col}: actual={actual_days} != expected={expected_days}"
        )
        return
    raise AssertionError(f"Unknown dynamic column rule: {rule}")


def _assert_table_parity(
    duckdb_path: Path,
    table_name: str,
    expected_stem: str,
    *,
    exclude_key: tuple[str, str] | None = None,
    run_window_utc: tuple[datetime, datetime] | None = None,
) -> int:
    spec = json.loads((EXPECTED_DIR / f"{expected_stem}.json").read_text(encoding="utf-8"))
    with (EXPECTED_DIR / f"{expected_stem}.csv").open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        expected_rows = list(reader)
        csv_cols = list(reader.fieldnames or [])

    if exclude_key is not None:
        col_name, bad_val = exclude_key
        expected_rows = [r for r in expected_rows if r[col_name] != bad_val]

    expected_cols = [c["name"] for c in spec["columns"]]
    expected_types = [c["duckdb_type"] for c in spec["columns"]]
    assert csv_cols == expected_cols

    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        desc = con.execute(f"DESCRIBE dbt_target.{table_name}").fetchall()
        actual_cols = [row[0] for row in desc]
        actual_types = [row[1] for row in desc]
        assert actual_cols == expected_cols, (
            f"{table_name} column names/order mismatch: {actual_cols} != {expected_cols}"
        )
        assert actual_types == expected_types, (
            f"{table_name} column types mismatch: {actual_types} != {expected_types}"
        )

        order_clause = ", ".join(spec["sort_by"])
        raw_rows = con.execute(
            f"SELECT * FROM dbt_target.{table_name} ORDER BY {order_clause}"
        ).fetchall()
    finally:
        con.close()

    assert len(raw_rows) == len(expected_rows), (
        f"{table_name} row count mismatch: actual={len(raw_rows)} != expected={len(expected_rows)}"
    )

    dynamic_cols: dict[str, str] = spec.get("dynamic_columns", {})
    for idx, (actual_tuple, exp_dict) in enumerate(zip(raw_rows, expected_rows, strict=True)):
        actual_map = dict(zip(actual_cols, actual_tuple, strict=True))
        for col in expected_cols:
            if col in dynamic_cols:
                _assert_dynamic_column(
                    idx,
                    col,
                    dynamic_cols[col],
                    actual_map,
                    run_window=run_window_utc,
                    assume_utc=True,
                )
                continue

            actual_str = _format_cell(actual_map[col])
            exp_str = exp_dict[col]
            assert actual_str == exp_str, (
                f"{table_name} row {idx} col {col!r} mismatch: "
                f"actual={actual_str!r} != expected={exp_str!r}"
            )
    return len(raw_rows)


def _assert_table_parity_oracle(
    conn: Any,
    target_schema: str,
    table_name: str,
    expected_stem: str,
    *,
    exclude_key: tuple[str, str] | None = None,
    run_window_db: tuple[datetime, datetime] | None = None,
) -> int:
    spec = json.loads((EXPECTED_DIR / f"{expected_stem}.json").read_text(encoding="utf-8"))
    with (EXPECTED_DIR / f"{expected_stem}.csv").open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        expected_rows = list(reader)
        csv_cols = list(reader.fieldnames or [])

    if exclude_key is not None:
        col_name, bad_val = exclude_key
        expected_rows = [r for r in expected_rows if r[col_name] != bad_val]

    expected_cols = [c["name"] for c in spec["columns"]]
    expected_types = [c["duckdb_type"] for c in spec["columns"]]
    assert csv_cols == expected_cols

    meta, raw_rows = describe_and_fetch_oracle(conn, target_schema, table_name, spec["sort_by"])
    actual_cols = [m[0] for m in meta]
    assert [c.lower() for c in actual_cols] == [c.lower() for c in expected_cols], (
        f"{table_name} column names/order mismatch: {actual_cols} != {expected_cols}"
    )
    for (col_name, ora_type, ora_prec, ora_scale), exp_type in zip(
        meta, expected_types, strict=True
    ):
        assert_oracle_type_matches(
            table_name, col_name, exp_type, ora_type, ora_prec, ora_scale
        )

    assert len(raw_rows) == len(expected_rows), (
        f"{table_name} row count mismatch: actual={len(raw_rows)} != expected={len(expected_rows)}"
    )

    type_by_col = dict(zip(expected_cols, expected_types, strict=True))
    dynamic_cols: dict[str, str] = spec.get("dynamic_columns", {})
    for idx, (actual_tuple, exp_dict) in enumerate(zip(raw_rows, expected_rows, strict=True)):
        actual_map = dict(zip(expected_cols, actual_tuple, strict=True))
        for col in expected_cols:
            if col in dynamic_cols:
                _assert_dynamic_column(
                    idx,
                    col,
                    dynamic_cols[col],
                    actual_map,
                    run_window=run_window_db,
                    assume_utc=False,
                )
                continue

            actual_str = format_oracle_cell(actual_map[col], type_by_col[col])
            exp_str = exp_dict[col]
            assert actual_str == exp_str, (
                f"{table_name} row {idx} col {col!r} mismatch: "
                f"actual={actual_str!r} != expected={exp_str!r}"
            )
    return len(raw_rows)


def _employees_xml_with_string_dept_id(tmp_path: Path) -> Path:
    xml_text = (INFA_FIXTURES / "wf_m_employees_load.XML").read_bytes().decode("latin-1")
    fixed = xml_text.replace(
        'DATATYPE ="integer" DEFAULTVALUE ="ERROR(&apos;transformation error&apos;)" '
        'DESCRIPTION ="" EXPRESSION ="MD5(department_nm)" EXPRESSIONTYPE ="GENERAL" '
        'NAME ="dept_hash" PICTURETEXT ="" PORTTYPE ="OUTPUT" PRECISION ="10"',
        'DATATYPE ="string" DEFAULTVALUE ="ERROR(&apos;transformation error&apos;)" '
        'DESCRIPTION ="" EXPRESSION ="MD5(department_nm)" EXPRESSIONTYPE ="GENERAL" '
        'NAME ="dept_hash" PICTURETEXT ="" PORTTYPE ="OUTPUT" PRECISION ="32"',
    ).replace(
        'DATATYPE ="integer" DESCRIPTION ="" FIELDNUMBER ="1" KEYTYPE ="PRIMARY KEY" '
        'NAME ="dept_id" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="10"',
        'DATATYPE ="string" DESCRIPTION ="" FIELDNUMBER ="1" KEYTYPE ="PRIMARY KEY" '
        'NAME ="dept_id" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="32"',
    )
    assert fixed.count('NAME ="dept_hash" PICTURETEXT ="" PORTTYPE ="OUTPUT" PRECISION ="32"') == 1
    assert fixed.count('NAME ="dept_id" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="32"') == 1
    out = tmp_path / "wf_m_employees_load.XML"
    out.write_bytes(fixed.encode("latin-1"))
    return out


def _load_employees_duckdb(duckdb_path: Path) -> None:
    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA hr; CREATE SCHEMA dbt_target;")
        con.execute(
            f"""
            CREATE TABLE hr.Employees AS
            SELECT
                CAST(Emp_id AS INTEGER) AS emp_id,
                CAST(first_name AS VARCHAR) AS first_name,
                CAST(last_name AS VARCHAR) AS last_name,
                CAST(hired_date AS TIMESTAMP) AS hired_date,
                CAST(last_upd_date AS TIMESTAMP) AS last_upd_date,
                CAST(salary AS DECIMAL(10, 2)) AS salary,
                CAST(dept_name AS VARCHAR) AS dept_name,
                CAST(NULLIF(loc_code, '') AS VARCHAR) AS loc_code
            FROM read_csv('{SAMPLE_DATA / "employees.csv"}', header=true, all_varchar=true)
            """
        )
    finally:
        con.close()


def _load_employees_oracle(conn: Any) -> None:
    recreate_oracle_table(
        conn,
        "HR",
        "EMPLOYEES",
        "EMP_ID NUMBER(10), FIRST_NAME VARCHAR2(100), LAST_NAME VARCHAR2(100), "
        "HIRED_DATE DATE, LAST_UPD_DATE DATE, SALARY NUMBER(10, 2), "
        "DEPT_NAME VARCHAR2(100), LOC_CODE VARCHAR2(20)",
    )
    with conn.cursor() as cur, (SAMPLE_DATA / "employees.csv").open(
        newline="", encoding="utf-8"
    ) as fh:
        for row in csv.DictReader(fh):
            cur.execute(
                "INSERT INTO HR.EMPLOYEES VALUES (:1, :2, :3, :4, :5, :6, :7, :8)",
                [
                    int(row["Emp_id"]),
                    row["first_name"],
                    row["last_name"],
                    datetime.fromisoformat(row["hired_date"]),
                    datetime.fromisoformat(row["last_upd_date"]),
                    Decimal(row["salary"]),
                    row["dept_name"],
                    row["loc_code"] or None,
                ],
            )


def _load_comptime_duckdb(duckdb_path: Path, *, include_baddate: bool) -> None:
    where_clause = "" if include_baddate else "WHERE DAILY_DATE_EARNED <> 'BADDATE'"
    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA flatfile; CREATE SCHEMA ora_biis; CREATE SCHEMA dbt_target;")
        con.execute(
            f"""
            CREATE TABLE flatfile.U0287D01 AS
            SELECT
                CAST(SSN AS VARCHAR) AS ssn,
                CAST(NAME AS VARCHAR) AS name,
                CAST(CURRENT_ACCT AS VARCHAR) AS current_acct,
                CAST(CURRENT_ORG AS VARCHAR) AS current_org,
                CAST(FLSA_STATUS AS VARCHAR) AS flsa_status,
                CAST(COMP_TIME_CUR_BAL AS DECIMAL(8, 2)) AS comp_time_cur_bal,
                CAST(COMP_TIME_YEAR_EARNED AS DECIMAL(4, 0)) AS comp_time_year_earned,
                CAST(PP_END_DATE AS VARCHAR) AS pp_end_date,
                CAST(DAILY_DATE_EARNED AS VARCHAR) AS daily_date_earned,
                CAST(COMP_TIME_RATE AS DECIMAL(6, 2)) AS comp_time_rate,
                CAST(COMP_TIME_HOURS AS DECIMAL(8, 2)) AS comp_time_hours,
                CAST(COMP_TIME_UNDEF AS DECIMAL(6, 0)) AS comp_time_undef
            FROM read_csv('{SAMPLE_DATA / "comptime_u0287d01.csv"}', header=true, all_varchar=true)
            {where_clause}
            """
        )
        con.execute(
            f"""
            CREATE TABLE ora_biis.PAY_PERIOD AS
            SELECT
                CAST(PP_NUM AS DECIMAL(2, 0)) AS pp_num,
                CAST(PP_END_YEAR AS DECIMAL(4, 0)) AS pp_end_year,
                CAST(PP_START_DTE AS TIMESTAMP) AS pp_start_dte,
                CAST(PP_END_DTE AS TIMESTAMP) AS pp_end_dte,
                CAST(LV_NUM AS DECIMAL(2, 0)) AS lv_num,
                CAST(LV_YEAR AS DECIMAL(4, 0)) AS lv_year,
                CAST(PAY_DTE AS TIMESTAMP) AS pay_dte,
                CAST(CURR_PP_FLAG AS VARCHAR) AS curr_pp_flag,
                CAST(NULLIF(HOLIDAY_1, '') AS TIMESTAMP) AS holiday_1,
                CAST(NULLIF(HOLIDAY_2, '') AS TIMESTAMP) AS holiday_2
            FROM read_csv('{SAMPLE_DATA / "pay_period.csv"}', header=true, all_varchar=true)
            """
        )
    finally:
        con.close()


def _load_comptime_oracle(conn: Any, *, include_baddate: bool) -> None:
    recreate_oracle_table(
        conn,
        "FLATFILE",
        "U0287D01",
        "SSN VARCHAR2(9), NAME VARCHAR2(30), CURRENT_ACCT VARCHAR2(8), "
        "CURRENT_ORG VARCHAR2(7), FLSA_STATUS VARCHAR2(1), "
        "COMP_TIME_CUR_BAL NUMBER(8, 2), COMP_TIME_YEAR_EARNED NUMBER(4, 0), "
        "PP_END_DATE VARCHAR2(10), DAILY_DATE_EARNED VARCHAR2(10), "
        "COMP_TIME_RATE NUMBER(6, 2), COMP_TIME_HOURS NUMBER(8, 2), "
        "COMP_TIME_UNDEF NUMBER(6, 0)",
    )
    recreate_oracle_table(
        conn,
        "ORA_BIIS",
        "PAY_PERIOD",
        "PP_NUM NUMBER(2, 0), PP_END_YEAR NUMBER(4, 0), "
        "PP_START_DTE DATE, PP_END_DTE DATE, LV_NUM NUMBER(2, 0), LV_YEAR NUMBER(4, 0), "
        "PAY_DTE DATE, CURR_PP_FLAG VARCHAR2(1), HOLIDAY_1 DATE, HOLIDAY_2 DATE",
    )
    with conn.cursor() as cur:
        with (SAMPLE_DATA / "comptime_u0287d01.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if not include_baddate and row["DAILY_DATE_EARNED"] == "BADDATE":
                    continue
                cur.execute(
                    "INSERT INTO FLATFILE.U0287D01 VALUES "
                    "(:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12)",
                    [
                        row["SSN"],
                        row["NAME"],
                        row["CURRENT_ACCT"],
                        row["CURRENT_ORG"],
                        row["FLSA_STATUS"],
                        Decimal(row["COMP_TIME_CUR_BAL"]),
                        int(row["COMP_TIME_YEAR_EARNED"]),
                        row["PP_END_DATE"],
                        row["DAILY_DATE_EARNED"],
                        Decimal(row["COMP_TIME_RATE"]),
                        Decimal(row["COMP_TIME_HOURS"]),
                        int(row["COMP_TIME_UNDEF"]),
                    ],
                )
        with (SAMPLE_DATA / "pay_period.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                cur.execute(
                    "INSERT INTO ORA_BIIS.PAY_PERIOD VALUES "
                    "(:1, :2, :3, :4, :5, :6, :7, :8, :9, :10)",
                    [
                        int(row["PP_NUM"]),
                        int(row["PP_END_YEAR"]),
                        datetime.fromisoformat(row["PP_START_DTE"]),
                        datetime.fromisoformat(row["PP_END_DTE"]),
                        int(row["LV_NUM"]),
                        int(row["LV_YEAR"]),
                        datetime.fromisoformat(row["PAY_DTE"]),
                        row["CURR_PP_FLAG"],
                        datetime.fromisoformat(row["HOLIDAY_1"]) if row["HOLIDAY_1"] else None,
                        datetime.fromisoformat(row["HOLIDAY_2"]) if row["HOLIDAY_2"] else None,
                    ],
                )


def _pseudossn_source_query() -> str:
    return f"""
        WITH pp AS (
            SELECT
                CAST(PP_NUM AS DECIMAL(2, 0)) AS pp_num,
                CAST(PP_END_YEAR AS DECIMAL(4, 0)) AS pp_end_year
            FROM read_csv('{SAMPLE_DATA / "pay_period.csv"}', header=true, all_varchar=true)
            WHERE CURR_PP_FLAG = 'Y'
        )
        SELECT
            CAST(p.SSN AS VARCHAR) AS ssn,
            CAST(p.CAN_CD AS VARCHAR) AS can_cd,
            CAST(p.PSEUDO_SSN AS VARCHAR) AS pseudossn,
            CAST(p.EIN AS VARCHAR) AS emplid,
            CAST(p.EMP_REC_NO AS VARCHAR) AS empl_rcd,
            CAST(COALESCE(NULLIF(p.LEGACY_APPT_NO, ''), '01') AS VARCHAR) AS appt_num,
            CAST(p.FIRST_NAME AS VARCHAR) AS emp_first_name,
            CAST(p.MIDDLE_INIT AS VARCHAR) AS emp_mid_init,
            CAST(p.LAST_NAME AS VARCHAR) AS emp_last_name,
            CAST(NULLIF(p.SEX, '') AS VARCHAR) AS sex,
            CAST(NULLIF(p.VET_PREF, '') AS VARCHAR) AS veterans_preference_cd,
            CAST(NULLIF(p.TENURE_CD, '') AS VARCHAR) AS tenure_cd,
            CAST(NULLIF(p.POSITION_CD, '') AS VARCHAR) AS position_num,
            CAST(NULLIF(p.CITIZENSHIP_STATUS, '') AS VARCHAR) AS us_citizenship_cd,
            CAST(NULLIF(p.APPT_TYPE_CD, '') AS VARCHAR) AS appt_type_cd,
            CAST(NULLIF(p.HIRE_DATE, '') AS TIMESTAMP) AS hire_date,
            CAST(NULLIF(p.HANDICAP_CODE, '') AS VARCHAR) AS handicap_cd,
            CAST(NULLIF(p.UNIF_ALLOW_CODE, '') AS VARCHAR) AS unf_allow_cd,
            CAST(NULLIF(p.UNIF_ALLOW_DATE, '') AS TIMESTAMP) AS unif_allow_date,
            CAST(NULLIF(p.UNIF_ALLOW_AMT, '') AS DECIMAL(10, 2)) AS unif_allow_amt,
            CAST(NULLIF(p.RSSSDP, '') AS VARCHAR) AS rsssdp,
            CAST(NULLIF(p.CEILING_CODE, '') AS VARCHAR) AS ceil_reporting_cd,
            CAST(NULLIF(p.FUNCTION_CODE, '') AS VARCHAR) AS functnl_classfctn_cd,
            CAST(NULLIF(p.EMPLOYEE_STATUS, '') AS VARCHAR) AS emp_status,
            CAST(NULLIF(p.MANAGER_STATUS, '') AS VARCHAR) AS manager_status,
            CAST(NULLIF(p.POSITION_SENS_CODE, '') AS VARCHAR) AS position_sensitivity_cd,
            CAST(NULLIF(p.CAREER_START_DATE, '') AS TIMESTAMP) AS career_start_date,
            CAST(NULLIF(p.CAREER_CONV_DATE, '') AS TIMESTAMP) AS career_conv_date,
            CAST(NULLIF(p.PROBATION_DATE, '') AS TIMESTAMP) AS probation_date,
            CAST(NULLIF(p.ABNORMAL_RATE_CODE, '') AS VARCHAR) AS abnormal_rate_cd,
            CAST(NULLIF(p.APPT_LIMIT_HRS, '') AS DECIMAL(10, 2)) AS appt_limit_hrs,
            CAST(NULLIF(p.APPT_LIMIT_PAY, '') AS DECIMAL(10, 2)) AS appt_limit_pay,
            CAST(NULLIF(p.LAST_PAY_CHANGE, '') AS TIMESTAMP) AS last_pay_change,
            CAST(NULLIF(p.CHARITY_AREA_CODE, '') AS VARCHAR) AS charity_area_cd,
            CAST(NULLIF(p.CHARITY_EFF_DATE, '') AS TIMESTAMP) AS charity_eff_date,
            CAST(NULLIF(p.CHARITY_DED_AMT, '') AS DECIMAL(10, 2)) AS charity_ded_amt,
            CAST(NULLIF(p.LAST_NOA, '') AS VARCHAR) AS last_noa_cd,
            CAST(NULLIF(p.QUARTERS_DEDUCTION, '') AS DECIMAL(10, 2)) AS quarters_ded_amt,
            CAST(NULLIF(p.SUBSIST_DEDUCTION, '') AS DECIMAL(10, 2)) AS subsist_ded_amt,
            CAST(NULLIF(p.PAY_BASIS, '') AS VARCHAR) AS pay_basis_cd,
            CAST(NULLIF(p.WORK_SCHEDULE, '') AS VARCHAR) AS work_schedule_cd,
            CAST(NULLIF(p.OCCUPATION_CODE, '') AS VARCHAR) AS occupation_cd,
            CAST(NULLIF(p.GEO_LOCATION, '') AS VARCHAR) AS duty_station,
            CAST(NULLIF(p.JOB_INDICATOR, '') AS VARCHAR) AS job_ind,
            CAST(NULLIF(p.REG_TEMP, '') AS VARCHAR) AS reg_temp_cd,
            CAST(NULLIF(p.SEPARATION_DATE, '') AS TIMESTAMP) AS seperation_date,
            CAST(
                NULLIF(p.PCA_CONTR_EFF_START_DATE, '') AS TIMESTAMP
            ) AS pca_contr_eff_start_date,
            CAST(
                NULLIF(p.PCA_CONTR_EFF_END_DATE, '') AS TIMESTAMP
            ) AS pca_contr_eff_end_date,
            CAST(NULLIF(p.MAX_ANNUAL_PAY, '') AS DECIMAL(10, 2)) AS max_annual_pay,
            CAST(NULLIF(p.PCA_BIWEEKLY_AMOUNT, '') AS DECIMAL(10, 2)) AS pca_biweekly_amt,
            CAST(NULLIF(p.PAY_PLAN_CD, '') AS VARCHAR) AS pay_plan_cd,
            CAST(NULLIF(p.APP_LIMIT_DATE, '') AS TIMESTAMP) AS appt_nte_dte,
            CAST(NULLIF(p.SPO_CD, '') AS VARCHAR) AS special_program_cd,
            CAST(NULLIF(p.TERM_ID, '') AS VARCHAR) AS term_id,
            COALESCE(
                CAST(NULLIF(p.EFFECTIVE_DATE, '') AS TIMESTAMP),
                TIMESTAMP '2026-12-01 00:00:00'
            ) AS effective_date,
            COALESCE(
                CAST(NULLIF(p.EFFECTIVE_SEQ, '') AS DECIMAL(5, 0)),
                CAST(0 AS DECIMAL(5, 0))
            ) AS effective_seq,
            CAST(NULLIF(p.PAY_TABL_NO, '') AS VARCHAR) AS pay_tabl_no,
            CAST(COALESCE(NULLIF(p.BUSINESS_UNIT, ''), 'HHS01') AS VARCHAR) AS business_unit,
            CAST(COALESCE(NULLIF(p.DEPTID, ''), p.CAN_CD) AS VARCHAR) AS deptid,
            CAST(NULLIF(p.PCA_CONTR_YEAR, '') AS DECIMAL(4, 0)) AS pca_contr_len_year,
            CAST(NULL AS VARCHAR) AS tk_num,
            pp.pp_num,
            pp.pp_end_year
        FROM read_csv('{SAMPLE_DATA / "pseudossn_file.csv"}', header=true, all_varchar=true) p
        CROSS JOIN pp
        WHERE LEFT(p.SSN, 1) NOT IN ('H', 'T')
          AND NULLIF(p.PSEUDO_SSN, '') IS NOT NULL
    """


def _load_pseudossn_duckdb(duckdb_path: Path) -> None:
    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA ora_biis; CREATE SCHEMA dbt_target;")
        con.execute(f"CREATE TABLE ora_biis.PSEUDOSSN_TBL AS {_pseudossn_source_query()}")
    finally:
        con.close()


def _duckdb_type_to_oracle(dtype: str) -> str:
    upper = dtype.strip().upper()
    if upper == "VARCHAR":
        return "VARCHAR2(255)"
    if upper == "TIMESTAMP":
        return "DATE"
    if upper.startswith("DECIMAL"):
        return upper.replace("DECIMAL", "NUMBER", 1)
    return upper


def _load_pseudossn_oracle(conn: Any) -> None:
    dcon = duckdb.connect(":memory:")
    try:
        dcon.execute(f"CREATE TABLE pseudossn_tbl AS {_pseudossn_source_query()}")
        desc = dcon.execute("DESCRIBE pseudossn_tbl").fetchall()
        rows = dcon.execute("SELECT * FROM pseudossn_tbl").fetchall()
    finally:
        dcon.close()

    cols_ddl = ", ".join(
        f'"{str(name).upper()}" {_duckdb_type_to_oracle(str(dtype))}' for name, dtype, *_ in desc
    )
    recreate_oracle_table(conn, "ORA_BIIS", "PSEUDOSSN_TBL", cols_ddl)
    placeholders = ", ".join(f":{i + 1}" for i in range(len(desc)))
    with conn.cursor() as cur:
        for row in rows:
            cur.execute(f"INSERT INTO ORA_BIIS.PSEUDOSSN_TBL VALUES ({placeholders})", list(row))


@pytest.mark.parametrize("engine", ENGINES)
def test_employees_sample_data_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    emp_xml = _employees_xml_with_string_dept_id(tmp_path)
    dbt_dir = _convert_workflow(
        emp_xml, "wf_m_employees_load", tmp_path, capsys, target_dialect=engine
    )

    if engine == "duckdb":
        duckdb_path = tmp_path / "employees.duckdb"
        _load_employees_duckdb(duckdb_path)

        start_utc = datetime.now(UTC)
        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        end_utc = datetime.now(UTC)

        dept_count = _assert_table_parity(
            duckdb_path,
            "dim_departments",
            "wf_m_employees_load__dim_departments",
        )
        party_count = _assert_table_parity(
            duckdb_path,
            "dim_party",
            "wf_m_employees_load__dim_party",
            run_window_utc=(start_utc, end_utc),
        )
        assert dept_count == 3
        assert party_count == 11
        return

    with oracle_parity_session(cfg, ("HR",)) as (conn, target_schema, target_pwd):
        _load_employees_oracle(conn)
        start_db = query_oracle_sysdate(conn)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
        )
        end_db = query_oracle_sysdate(conn)

        dept_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "dim_departments",
            "wf_m_employees_load__dim_departments",
        )
        party_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "dim_party",
            "wf_m_employees_load__dim_party",
            run_window_db=(start_db, end_db),
        )
        assert dept_count == 3
        assert party_count == 11

        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            select="dim_departments",
        )
        assert (
            _assert_table_parity_oracle(
                conn,
                target_schema,
                "dim_departments",
                "wf_m_employees_load__dim_departments",
            )
            == 3
        )


@pytest.mark.parametrize("engine", ENGINES)
def test_comptime_valid_dates_sample_data_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    dbt_dir = _convert_workflow(
        INFA_FIXTURES / "hhs_comptime.xml",
        "wf_COMPTIME",
        tmp_path,
        capsys,
        target_dialect=engine,
    )
    if engine == "duckdb":
        duckdb_path = tmp_path / "comptime_valid.duckdb"
        _load_comptime_duckdb(duckdb_path, include_baddate=False)

        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")

        row_count = _assert_table_parity(
            duckdb_path,
            "comp_time_daily_tbl",
            "hhs_comptime__comp_time_daily_tbl",
            exclude_key=("ssn", "000010008"),
        )
        assert row_count == 8
        return

    with oracle_parity_session(cfg, ("FLATFILE", "ORA_BIIS")) as (conn, target_schema, target_pwd):
        _load_comptime_oracle(conn, include_baddate=False)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
        )
        row_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "comp_time_daily_tbl",
            "hhs_comptime__comp_time_daily_tbl",
            exclude_key=("ssn", "000010008"),
        )
        assert row_count == 8


@pytest.mark.parametrize("engine", ENGINES)
def test_comptime_full_csv_with_baddate_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    dbt_dir = _convert_workflow(
        INFA_FIXTURES / "hhs_comptime.xml",
        "wf_COMPTIME",
        tmp_path,
        capsys,
        target_dialect=engine,
    )
    if engine == "duckdb":
        duckdb_path = tmp_path / "comptime_full.duckdb"
        _load_comptime_duckdb(duckdb_path, include_baddate=True)

        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")

        row_count = _assert_table_parity(
            duckdb_path,
            "comp_time_daily_tbl",
            "hhs_comptime__comp_time_daily_tbl",
        )
        assert row_count == 9
        return

    with oracle_parity_session(cfg, ("FLATFILE", "ORA_BIIS")) as (conn, target_schema, target_pwd):
        _load_comptime_oracle(conn, include_baddate=True)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
        )
        row_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "comp_time_daily_tbl",
            "hhs_comptime__comp_time_daily_tbl",
        )
        assert row_count == 9


@pytest.mark.parametrize("engine", ENGINES)
def test_pseudossn_archive_sample_data_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    dbt_dir = _convert_workflow(
        INFA_FIXTURES / "hhs_pseudossn.xml",
        "wf_Pseudossn",
        tmp_path,
        capsys,
        target_dialect=engine,
        allow_partial_workflow=True,
    )
    mart_sql = (dbt_dir / "models/marts/pseudossn/hi_arch_pseudossn_tbl.sql").read_text(
        encoding="utf-8"
    )
    assert "TODO(inf2dbt)" not in mart_sql

    if engine == "duckdb":
        duckdb_path = tmp_path / "pseudossn.duckdb"
        _load_pseudossn_duckdb(duckdb_path)

        _run_dbt_build(
            dbt_dir,
            duckdb_path,
            tmp_path / "profiles",
            select="+hi_arch_pseudossn_tbl",
        )

        row_count = _assert_table_parity(
            duckdb_path,
            "hi_arch_pseudossn_tbl",
            "hhs_pseudossn__hi_arch_pseudossn_tbl",
        )
        assert row_count == 5
        return

    with oracle_parity_session(cfg, ("ORA_BIIS",)) as (conn, target_schema, target_pwd):
        _load_pseudossn_oracle(conn)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            select="+hi_arch_pseudossn_tbl",
        )
        row_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "hi_arch_pseudossn_tbl",
            "hhs_pseudossn__hi_arch_pseudossn_tbl",
        )
        assert row_count == 5

        ex = DbApiExecutor(conn, dialect="oracle")
        spec = TableReconcileSpec(
            model_name="hi_arch_pseudossn_tbl",
            source_table="ORA_BIIS.PSEUDOSSN_TBL",
            target_table=f"{target_schema}.HI_ARCH_PSEUDOSSN_TBL",
            join_columns=("ssn",),
            source_dialect="oracle",
            target_dialect="oracle",
        )
        suite = ReconcileSuiteConfig(tables=[spec], tier="all", engine="duckdb")
        recon = run_reconciliation(suite, lambda _spec, _side: ex, engine_name="oracle")
        assert recon.status == "PASS", [
            (d.code, d.message) for d in recon.diagnostics
        ]


@pytest.mark.parametrize("engine", ENGINES)
def test_negative_mutation_causes_parity_failure(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)

    dbt_dir = _convert_workflow(
        INFA_FIXTURES / "hhs_comptime.xml",
        "wf_COMPTIME",
        tmp_path,
        capsys,
        target_dialect=engine,
    )
    model_path = dbt_dir / "models/marts/comp_time/comp_time_daily_tbl.sql"
    sql = model_path.read_text(encoding="utf-8")
    rate_type = "number(6, 2)" if engine == "oracle" else "decimal(6, 2)"
    mutated = sql.replace(
        f"cast(comp_time_rate as {rate_type}) as comp_time_rate",
        f"cast(round(comp_time_rate, 0) as {rate_type}) as comp_time_rate",
    )
    assert mutated != sql
    model_path.write_text(mutated, encoding="utf-8")

    if engine == "duckdb":
        duckdb_path = tmp_path / "mut_rounding.duckdb"
        _load_comptime_duckdb(duckdb_path, include_baddate=False)
        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        with pytest.raises(AssertionError, match="comp_time_rate"):
            _assert_table_parity(
                duckdb_path,
                "comp_time_daily_tbl",
                "hhs_comptime__comp_time_daily_tbl",
                exclude_key=("ssn", "000010008"),
            )
        return

    with oracle_parity_session(cfg, ("FLATFILE", "ORA_BIIS")) as (conn, target_schema, target_pwd):
        _load_comptime_oracle(conn, include_baddate=False)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
        )
        with pytest.raises(AssertionError, match="comp_time_rate"):
            _assert_table_parity_oracle(
                conn,
                target_schema,
                "comp_time_daily_tbl",
                "hhs_comptime__comp_time_daily_tbl",
                exclude_key=("ssn", "000010008"),
            )
