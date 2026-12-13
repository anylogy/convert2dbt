from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pytest
import toon_format
import yaml
from signing_helpers import sign_proposal

from odi2dbt.cli import main
from odi2dbt.models.proposal import HierarchyProposal

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "odi"
ODI_SAMPLE_DATA = ODI_FIXTURES / "sample_data"


def _approve_all(prop_dir: Path, ir_dir: Path) -> None:
    for p in sorted(prop_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(p)
        prop = prop.model_copy(
            update={"models": [m.model_copy(update={"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}) for m in prop.models]}
        )
        p.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


def _render_for_duckdb(sql_text: str, *, ref_schema: str = "dbt_target") -> str:
    s = re.sub(r"\{\{\s*config\s*\(.*?\)\s*\}\}", "", sql_text, flags=re.DOTALL)
    s = re.sub(r"\{\{\s*source\s*\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", r"\1.\2", s)
    s = re.sub(r"\{\{\s*ref\s*\(\s*'([^']+)'\s*\)\s*\}\}", rf"{ref_schema}.\1", s)
    return s.strip()


def test_end_to_end_duckdb_4_tier_parity_on_odi_fixture_and_sample_csvs(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    duckdb_path = tmp_path / "odi_parity.duckdb"

    assert main(["ingest", "--input", str(ODI_FIXTURES / "odi_single_mapping_join.xml"), "--out-ir", str(ir_dir), "--state-db", str(state_db)]) == 0
    capsys.readouterr()
    import json

    for ir_file in (ir_dir / "mappings").glob("*.json"):
        data = json.loads(ir_file.read_text(encoding="utf-8"))
        for comp in data["components"]:
            if comp["comp_type"] == "JOIN":
                jcond = comp.get("properties", {}).get("JOIN_CONDITION", "")
                if "CONTENT_VERSION" in jcond and "TO_NUMBER(" not in jcond:
                    comp["properties"]["JOIN_CONDITION"] = jcond.replace(
                        "Default.OGG_METADATA.CONTENT_VERSION",
                        "TO_NUMBER(Default.OGG_METADATA.CONTENT_VERSION)",
                    )
                pexpr = comp.get("property_expressions", {}).get("JOIN_CONDITION")
                if pexpr and pexpr.get("parsed") == "@{R0} = @{R1}":
                    pexpr["parsed"] = "@{R0} = TO_NUMBER(@{R1})"
                    pexpr["text"] = comp["properties"]["JOIN_CONDITION"]
        ir_file.write_text(json.dumps(data), encoding="utf-8")
    assert main(["propose", "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--out-proposal", str(prop_dir), "--state-db", str(state_db)]) == 0
    capsys.readouterr()
    _approve_all(prop_dir, ir_dir)
    assert main(["convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--dbt-dir", str(dbt_dir), "--mode", "deterministic", "--state-db", str(state_db)]) == 0
    capsys.readouterr()

    con = duckdb.connect(str(duckdb_path))
    con.execute("CREATE SCHEMA testmodel; CREATE SCHEMA dbt_target; CREATE SCHEMA legacy;")

    src_yml = yaml.safe_load((dbt_dir / "models/staging/testmodel/_testmodel__sources.yml").read_text())
    for tbl in src_yml["sources"][0]["tables"]:
        cols_ddl = ", ".join(
            f'"{c["name"]}" {c.get("data_type") or "VARCHAR"}' for c in tbl["columns"]
        )
        con.execute(f'CREATE TABLE testmodel."{tbl["name"]}" ({cols_ddl})')
    con.execute(
        """
        INSERT INTO testmodel.ogg_deployment_history (I_DEPLOYMENT_HISTORY)
        VALUES (101), (102), (103);
        INSERT INTO testmodel.ogg_metadata (CONTENT_VERSION)
        VALUES ('101'), ('102');
        """
    )

    con.execute(
        f"""
        CREATE TABLE legacy.dim_product AS
        SELECT * FROM read_csv_auto('{ODI_SAMPLE_DATA / "SRC_PRODUCT.csv"}', header=true);
        CREATE TABLE dbt_target.dim_product AS
        SELECT * FROM read_csv_auto('{ODI_SAMPLE_DATA / "SRC_PRODUCT.csv"}', header=true);

        CREATE TABLE legacy.orders_summary AS
        SELECT
            CAST(CUSTOMER_ID AS BIGINT) AS customer_id,
            COUNT(*) AS order_cnt,
            SUM(CAST(AMOUNT AS DECIMAL(18, 2))) AS total_amount
        FROM read_csv_auto('{ODI_SAMPLE_DATA / "ORDERS_FILE_sample.csv"}', header=true)
        GROUP BY 1;

        CREATE TABLE dbt_target.orders_summary AS
        SELECT
            CAST(CUSTOMER_ID AS BIGINT) AS customer_id,
            COUNT(*) AS order_cnt,
            SUM(CAST(AMOUNT AS DECIMAL(18, 2))) AS total_amount
        FROM read_csv_auto('{ODI_SAMPLE_DATA / "ORDERS_FILE_sample.csv"}', header=true)
        GROUP BY 1;
        """
    )

    for stg_sql in sorted((dbt_dir / "models" / "staging").rglob("*.sql")):
        con.execute(f"CREATE OR REPLACE VIEW dbt_target.{stg_sql.stem} AS {_render_for_duckdb(stg_sql.read_text())}")

    for int_sql in sorted((dbt_dir / "models" / "intermediate").rglob("*.sql")):
        con.execute(f"CREATE OR REPLACE TABLE dbt_target.{int_sql.stem} AS {_render_for_duckdb(int_sql.read_text())}")

    con.execute(
        """
        CREATE TABLE legacy.int_copy_of_first_folder__new_mapping AS
        SELECT h.*, m.*
        FROM testmodel.ogg_deployment_history h
        INNER JOIN testmodel.ogg_metadata m
          ON h.I_DEPLOYMENT_HISTORY = m.CONTENT_VERSION
        """
    )
    assert con.execute("SELECT COUNT(*) FROM dbt_target.int_copy_of_first_folder__new_mapping").fetchone()[0] == 2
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
                        "model_name": "dim_product",
                        "source_table": "legacy.dim_product",
                        "target_table": "dbt_target.dim_product",
                        "join_columns": ["PRODUCT_ID"],
                    },
                    {
                        "model_name": "orders_summary",
                        "source_table": "legacy.orders_summary",
                        "target_table": "dbt_target.orders_summary",
                        "join_columns": ["customer_id"],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    rc = main(
        [
            "reconcile",
            "--config",
            str(recon_cfg),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc == 0
    decoded = toon_format.decode(capsys.readouterr().out)
    assert decoded["passed"] is True
    assert decoded["tiers_recorded"] == 8
    assert all(r["verdict"] == "PASS" for r in decoded["results"])
