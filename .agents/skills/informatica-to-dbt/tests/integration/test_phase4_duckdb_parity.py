from __future__ import annotations

from pathlib import Path

import duckdb
import jinja2
import pytest
import toon_format
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.state.ledger import StateLedger

REPO_ROOT = Path(__file__).resolve().parents[5]
EMPLOYEES_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_employees_load.XML"


def _render_dbt_sql_for_duckdb(
    sql_text: str,
    *,
    var_values: dict[str, str],
    ref_schema: str = "dbt_target",
) -> str:
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    rendered = env.from_string(sql_text).render(
        config=lambda **_kw: "",
        source=lambda src, tbl: f"{src}.{tbl}",
        ref=lambda name: f"{ref_schema}.{name}",
        var=lambda key, default=None: var_values.get(key.lower(), default),
        run_started_at="CURRENT_TIMESTAMP",
        is_incremental=lambda: False,
    )
    return rendered.strip()


def test_end_to_end_duckdb_4_tier_parity_on_employees_fixture(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert EMPLOYEES_XML.is_file()
    xml_text = EMPLOYEES_XML.read_bytes().decode("latin-1")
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
    employees_xml = tmp_path / "wf_m_employees_load.XML"
    employees_xml.write_bytes(fixed.encode("latin-1"))
    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    duckdb_path = tmp_path / "parity.duckdb"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(employees_xml),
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
                "wf_m_employees_load",
                "--out-proposal",
                str(proposals_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    for proposal_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(proposal_file)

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
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    csv_path = tmp_path / "employees.csv"
    csv_path.write_text(
        "emp_id,first_name,last_name,hired_date,last_upd_date,salary,dept_name,loc_code\n"
        "1,Ada,Lovelace,2022-03-15 00:00:00,2025-01-01 00:00:00,150000,Engineering,IST\n"
        "2,Grace,Hopper,2021-06-01 00:00:00,2025-01-01 00:00:00,160000,Engineering,IST\n"
        "3,Alan,Turing,2023-01-10 00:00:00,2025-01-01 00:00:00,155000,Research,ANK\n"
        "4,Old,Hire,2019-05-20 00:00:00,2025-01-01 00:00:00,120000,Engineering,IST\n"
        "5,ABCDE,FilteredVar,2022-07-01 00:00:00,2025-01-01 00:00:00,110000,Engineering,IST\n"
        "6,Bob,YYY,2022-08-01 00:00:00,2025-01-01 00:00:00,115000,Research,ANK\n"
        "7,Carol,ZeroDept,2022-09-01 00:00:00,2025-01-01 00:00:00,105000,000_Archive,IZM\n"
        "8,Dave,ZzzDept,2022-10-01 00:00:00,2025-01-01 00:00:00,100000,ZZZ,IZM\n",
        encoding="utf-8",
    )

    con = duckdb.connect(str(duckdb_path))
    con.execute("CREATE SCHEMA hr; CREATE SCHEMA dbt_target; CREATE SCHEMA legacy;")
    con.execute(
        f"""
        CREATE TABLE hr.employees AS
        SELECT
            CAST(emp_id AS INTEGER) AS emp_id,
            CAST(first_name AS VARCHAR) AS first_name,
            CAST(last_name AS VARCHAR) AS last_name,
            CAST(hired_date AS TIMESTAMP) AS hired_date,
            CAST(last_upd_date AS TIMESTAMP) AS last_upd_date,
            CAST(salary AS INTEGER) AS salary,
            CAST(dept_name AS VARCHAR) AS dept_name,
            CAST(loc_code AS VARCHAR) AS loc_code
        FROM read_csv_auto('{csv_path}', header=true)
        """
    )

    var_values = {"var100": "ABCDE", "var200": "200"}
    stg_sql = _render_dbt_sql_for_duckdb(
        (dbt_dir / "models/staging/hr/stg_hr__employees.sql").read_text(encoding="utf-8"),
        var_values=var_values,
    )
    con.execute(f"CREATE VIEW dbt_target.stg_hr__employees AS {stg_sql}")
    int_sql = _render_dbt_sql_for_duckdb(
        (
            dbt_dir / "models/intermediate/conversion_from_infa/int_employees_load__enriched.sql"
        ).read_text(encoding="utf-8"),
        var_values=var_values,
    )
    con.execute(f"CREATE VIEW dbt_target.int_employees_load__enriched AS {int_sql}")

    dim_dept_sql = _render_dbt_sql_for_duckdb(
        (
            dbt_dir / "models/marts/conversion_from_infa/dim_departments.sql"
        ).read_text(encoding="utf-8"),
        var_values=var_values,
    )
    con.execute(f"CREATE TABLE dbt_target.dim_departments AS {dim_dept_sql}")

    dim_party_sql = _render_dbt_sql_for_duckdb(
        (dbt_dir / "models/marts/conversion_from_infa/dim_party.sql").read_text(
            encoding="utf-8"
        ),
        var_values=var_values,
    )
    con.execute(f"CREATE TABLE dbt_target.dim_party AS {dim_party_sql}")

    dept_rows = con.execute(
        "SELECT dept_name, cnt FROM dbt_target.dim_departments ORDER BY dept_name"
    ).fetchall()
    assert dept_rows == [("Engineering", 2), ("Research", 1)]

    party_count = con.execute("SELECT COUNT(*) FROM dbt_target.dim_party").fetchone()[0]
    assert party_count == 7

    con.execute(
        """
        CREATE TABLE legacy.dim_departments AS
        SELECT
            md5(dept_name) AS dept_id,
            dept_name,
            CAST(COUNT(*) AS BIGINT) AS cnt
        FROM hr.employees
        WHERE hired_date > TIMESTAMP '2020-01-01 00:00:00'
          AND SUBSTR(dept_name, 1, 3) <> '000'
          AND first_name <> 'ABCDE'
          AND dept_name <> 'ZZZ'
          AND last_name <> 'YYY'
        GROUP BY dept_name
        """
    )
    con.execute(
        """
        CREATE TABLE legacy.dim_party AS
        SELECT
            CAST(NULL AS INTEGER) AS party_id,
            first_name || ' ' || last_name AS full_name,
            hired_date AS dated_hired,
            -- Informatica DATE_DIFF returns fractional days; the integer target column
            -- converts it on write.
            CAST(
                DATE_DIFF('microsecond', hired_date, CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
                / 1000000.0 / 86400.0 AS INTEGER
            ) AS days_employeed,
            CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS created_ts,
            'Y' AS active_ind,
            CAST(NULL AS VARCHAR) AS location_name
        FROM hr.employees
        WHERE hired_date > TIMESTAMP '2020-01-01 00:00:00'
        """
    )
    con.close()

    recon_cfg = tmp_path / "reconcile_config.yml"
    recon_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(duckdb_path),
                "tables": [
                    {
                        "model_name": "dim_departments",
                        "source_table": "legacy.dim_departments",
                        "target_table": "dbt_target.dim_departments",
                        "join_columns": ["dept_id"],
                    },
                    {
                        "model_name": "dim_party",
                        "source_table": "legacy.dim_party",
                        "target_table": "dbt_target.dim_party",
                        "join_columns": ["full_name"],
                        "drop_columns": ["created_ts"],
                        "threshold_columns": {
                            "days_employeed": {"abs_tol": 0.01, "reason": "day rounding"}
                        },
                    },
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    rc_rec = main(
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
    assert rc_rec == 0
    rec_out = toon_format.decode(capsys.readouterr().out)
    assert rec_out["status"] == "PASS"
    assert len(rec_out["reconciliations"]) == 8
    assert all(r["verdict"] == "PASS" for r in rec_out["reconciliations"])

    rc_mode_a = main(
        [
            "reconcile",
            "--config",
            str(recon_cfg),
            "--engine",
            "audit-helper-ext",
            "--out-dir",
            str(dbt_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_mode_a != 0
    mode_a_out = toon_format.decode(capsys.readouterr().out)
    assert mode_a_out["status"] != "PASS"
    assert {r["verdict"] for r in mode_a_out["reconciliations"]} == {"NOT_RUN"}
    assert (dbt_dir / "analyses/reconcile/reconcile_dim_departments.sql").is_file()
    assert (dbt_dir / "analyses/reconcile/reconcile_dim_party.sql").is_file()

    con2 = duckdb.connect(str(duckdb_path))
    con2.execute("UPDATE dbt_target.dim_departments SET cnt = cnt + 5 WHERE dept_name = 'Research'")
    con2.close()

    rc_fail = main(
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
    assert rc_fail == 1
    fail_out = toon_format.decode(capsys.readouterr().out)
    assert fail_out["status"] == "FAIL"
    diag_codes = {d["code"] for d in fail_out["diagnostics"]}
    assert "INF-REC-002" in diag_codes
    assert "INF-REC-003" in diag_codes

    with StateLedger(state_db) as ledger:
        assert len(ledger.list_reconciliations()) >= 8
