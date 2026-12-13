from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import duckdb
from cli_pipeline_harness import DbtDuckdbProject, run_cli_pipeline
from test_issue40_session_settings import _build_session_xml, _run_pipeline

REPO_ROOT = Path(__file__).resolve().parents[5]
LES_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "hhs_les.xml"

_INSERT_ONLY_TARGET = {"Truncate target table option": "NO", "Insert": "YES"}


def _mart_table(con: duckdb.DuckDBPyConnection) -> str:
    rows = con.execute(
        "select table_schema from information_schema.tables "
        "where lower(table_name) = 'fact_orders'"
    ).fetchall()
    assert len(rows) == 1, rows
    return f"{rows[0][0]}.fact_orders"


def test_insert_only_keyed_target_rerun_keeps_existing_rows(tmp_path: Path) -> None:
    xml_path = tmp_path / "orders.xml"
    xml_path.write_text(_build_session_xml(tgt_ext_attrs=_INSERT_ONLY_TARGET), encoding="utf-8")
    run = run_cli_pipeline(xml_path, tmp_path / "work")
    assert run.convert_rc == 0, run.convert
    assert run.status() == "CONVERTED"

    db_path = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("create schema ora_fin")
    con.execute("create table ora_fin.ORDERS_DEF (ORDER_ID integer, AMT decimal(10, 2))")
    con.execute("insert into ora_fin.ORDERS_DEF values (1, 10.00), (2, 20.00)")
    con.close()

    project = DbtDuckdbProject(run.dbt_dir, db_path, tmp_path / "profiles")
    project.run()
    con = duckdb.connect(str(db_path))
    table = _mart_table(con)
    first = con.execute(f"select order_id, amt from {table} order by 1").fetchall()
    assert first == [(1, Decimal("10.00")), (2, Decimal("20.00"))]
    con.execute("update ora_fin.ORDERS_DEF set AMT = 99.00 where ORDER_ID = 1")
    con.execute("insert into ora_fin.ORDERS_DEF values (3, 30.00)")
    con.close()

    project.run()
    con = duckdb.connect(str(db_path))
    second = con.execute(f"select order_id, amt from {table} order by 1").fetchall()
    con.close()
    assert second == [(1, Decimal("10.00")), (2, Decimal("20.00")), (3, Decimal("30.00"))]

    mart_sql = run.model_sql("models/marts/fin/fact_orders.sql")
    assert "materialized='incremental'" in mart_sql
    assert "incremental_strategy='append'" in mart_sql
    assert "unique_key" not in mart_sql
    assert "not exists" in mart_sql and "{{ this }}" in mart_sql


def test_data_driven_insert_only_flags_also_use_anti_join(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _build_session_xml(
            session_attrs={"Treat source rows as": "Data driven"},
            upd_expr="DD_INSERT",
            tgt_ext_attrs=_INSERT_ONLY_TARGET,
        ),
    )
    sql = out["mart"].content
    assert "incremental_strategy='append'" in sql
    assert "unique_key" not in sql
    assert "not exists" in sql
    assert not [d for d in out["result"].diagnostics if d.severity.value == "ERROR"]


def test_insert_only_without_primary_key_stays_plain_append(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _build_session_xml(tgt_ext_attrs=_INSERT_ONLY_TARGET, include_pk=False),
    )
    sql = out["mart"].content
    assert "not exists" not in sql
    assert any("no PRIMARY KEY" in w for w in [d.message for d in out["result"].diagnostics])


def test_les_primary_data_fixture_is_anti_join_not_merge(tmp_path: Path) -> None:
    run = run_cli_pipeline(LES_XML, tmp_path / "work", dialect="oracle")
    assert run.status("m_LES_Load_LES_PRIMARY_DATA_TBL") == "CONVERTED"
    sql_files = list(run.dbt_dir.glob("models/marts/**/les_primary_data_tbl.sql"))
    assert len(sql_files) == 1, sql_files
    sql = sql_files[0].read_text(encoding="utf-8")
    assert "incremental_strategy='append'" in sql
    assert "unique_key" not in sql
    assert "merge" not in sql
    assert "not exists" in sql
    assert "\nselect *\n" not in sql
    for col in ("pp_end_year", "pp_num", "les_number", "pseudossn"):
        assert f"infa_tgt.{col} = ins_src.{col}" in sql
