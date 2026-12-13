from __future__ import annotations

import csv
import functools
import json
import os
import subprocess
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from lxml import etree
from oracle_harness import (
    assert_oracle_type_matches,
    describe_and_fetch_oracle,
    format_oracle_cell,
    oracle_parity_session,
    recreate_oracle_table,
    resolve_oracle_config,
    run_dbt_build_oracle,
)

from odi2dbt.cli import main
from odi2dbt.validate.dbt_validator import find_dbt_executable

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "odi"
SAMPLE_DATA = ODI_FIXTURES / "sample_data"
EXPECTED_DIR = SAMPLE_DATA / "expected"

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


def _approve_proposals(
    proposals_dir: Path, ir_dir: Path, *, clear_blockers: bool = False
) -> None:
    from signing_helpers import sign_proposal

    from odi2dbt.models.proposal import HierarchyProposal

    for prop_file in sorted(proposals_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(prop_file)
        if clear_blockers:
            prop = prop.model_copy(
                update={"models": [m.model_copy(update={"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}) for m in prop.models]}
            )
        prop_file.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


def _extract_single_mapping_xml(src_xml: Path, mapping_name: str, out_xml: Path) -> Path:
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True)
    tree = etree.parse(str(src_xml), parser)
    root = tree.getroot()
    target_id: str | None = None
    for obj in root.findall("./Object[@class='com.sunopsis.dwg.dbobj.SnpMapping']"):
        name_el = obj.find("./Field[@name='Name']")
        if name_el is not None and (name_el.text or "").strip() == mapping_name:
            id_el = obj.find("./Field[@name='IMapping']")
            target_id = (id_el.text or "").strip() if id_el is not None else None
            break
    assert target_id is not None, f"Mapping {mapping_name!r} not found in {src_xml.name}"
    for obj in list(root.findall("./Object")):
        cls = obj.get("class", "")
        if cls.endswith(".SnpPackage") or cls.endswith(".SnpStep"):
            root.remove(obj)
        elif cls.endswith(".SnpMapping"):
            id_el = obj.find("./Field[@name='IMapping']")
            if id_el is None or (id_el.text or "").strip() != target_id:
                root.remove(obj)
    out_xml.write_bytes(etree.tostring(tree, xml_declaration=True, encoding="ISO-8859-1"))
    return out_xml


def _resolve_explicit_join_cast(ir_dir: Path) -> None:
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


def _convert_odi_fixture(
    xml_path: Path,
    work_dir: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    target_dialect: str = "duckdb",
    clear_blockers: bool = False,
    explicit_join_cast: bool = False,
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
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_ingest == 0, capsys.readouterr()
    capsys.readouterr()
    if explicit_join_cast:
        _resolve_explicit_join_cast(ir_dir)

    rc_propose = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_propose == 0, capsys.readouterr()
    capsys.readouterr()

    _approve_proposals(proposals_dir, ir_dir, clear_blockers=clear_blockers)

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
        ]
    )
    out = capsys.readouterr()
    assert rc_convert == 0, f"convert failed (rc={rc_convert}):\n{out.out}\n{out.err}"
    return dbt_dir


def _run_dbt_build(dbt_dir: Path, duckdb_path: Path, profiles_dir: Path) -> None:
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

    build = subprocess.run(
        [
            dbt_exe,
            "build",
            "--exclude",
            "source:*",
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


def _assert_table_parity(
    duckdb_path: Path,
    table_name: str,
    expected_stem: str,
) -> int:
    spec = json.loads((EXPECTED_DIR / f"{expected_stem}.json").read_text(encoding="utf-8"))
    with (EXPECTED_DIR / f"{expected_stem}.csv").open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        expected_rows = list(reader)
        csv_cols = list(reader.fieldnames or [])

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

    for idx, (actual_tuple, exp_dict) in enumerate(zip(raw_rows, expected_rows, strict=True)):
        actual_map = dict(zip(actual_cols, actual_tuple, strict=True))
        for col in expected_cols:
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
) -> int:
    spec = json.loads((EXPECTED_DIR / f"{expected_stem}.json").read_text(encoding="utf-8"))
    with (EXPECTED_DIR / f"{expected_stem}.csv").open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        expected_rows = list(reader)
        csv_cols = list(reader.fieldnames or [])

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
    for idx, (actual_tuple, exp_dict) in enumerate(zip(raw_rows, expected_rows, strict=True)):
        actual_map = dict(zip(expected_cols, actual_tuple, strict=True))
        for col in expected_cols:
            actual_str = format_oracle_cell(actual_map[col], type_by_col[col])
            exp_str = exp_dict[col]
            assert actual_str == exp_str, (
                f"{table_name} row {idx} col {col!r} mismatch: "
                f"actual={actual_str!r} != expected={exp_str!r}"
            )
    return len(raw_rows)


def _load_testmodel_sources(
    duckdb_path: Path,
    dbt_dir: Path,
    *,
    include_metadata: bool,
    include_null_keys: bool = False,
) -> None:
    src_yml = yaml.safe_load(
        (dbt_dir / "models/staging/testmodel/_testmodel__sources.yml").read_text(encoding="utf-8")
    )
    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA testmodel; CREATE SCHEMA dbt_target;")
        for tbl in src_yml["sources"][0]["tables"]:
            cols_ddl = ", ".join(
                f'"{c["name"]}" {c.get("data_type") or "VARCHAR"}' for c in tbl["columns"]
            )
            con.execute(f'CREATE TABLE testmodel."{tbl["name"]}" ({cols_ddl})')
        hist_vals = "(101), (102), (103), (NULL)" if include_null_keys else "(101), (102), (103)"
        con.execute(
            f"INSERT INTO testmodel.ogg_deployment_history (I_DEPLOYMENT_HISTORY) "
            f"VALUES {hist_vals}"
        )
        if include_metadata:
            meta_vals = "('101'), ('102'), (NULL)" if include_null_keys else "('101'), ('102')"
            con.execute(
                f"INSERT INTO testmodel.ogg_metadata (CONTENT_VERSION) VALUES {meta_vals}"
            )
    finally:
        con.close()


def _load_testmodel_sources_oracle(
    conn: Any,
    dbt_dir: Path,
    *,
    include_metadata: bool,
    include_null_keys: bool = False,
) -> None:
    src_yml = yaml.safe_load(
        (dbt_dir / "models/staging/testmodel/_testmodel__sources.yml").read_text(encoding="utf-8")
    )
    for tbl in src_yml["sources"][0]["tables"]:
        cols_ddl = ", ".join(
            f'"{c["name"].upper()}" {c.get("data_type") or "VARCHAR2(255)"}'
            for c in tbl["columns"]
        )
        recreate_oracle_table(conn, "TESTMODEL", tbl.get("identifier") or tbl["name"], cols_ddl)
    with conn.cursor() as cur:
        hist_vals = (101, 102, 103, None) if include_null_keys else (101, 102, 103)
        for v in hist_vals:
            cur.execute(
                "INSERT INTO TESTMODEL.OGG_DEPLOYMENT_HISTORY (I_DEPLOYMENT_HISTORY) VALUES (:1)",
                [v],
            )
        if include_metadata:
            meta_vals = ("101", "102", None) if include_null_keys else ("101", "102")
            for v in meta_vals:
                cur.execute(
                    "INSERT INTO TESTMODEL.OGG_METADATA (CONTENT_VERSION) VALUES (:1)",
                    [v],
                )


def _load_bdc_customer_oracle(conn: Any) -> None:
    recreate_oracle_table(
        conn,
        "SOURCEFILES",
        "CUSTOMER_SRC_FILE_CSV",
        "CUSTOMER_ID NUMBER(38, 0), FIRST_NAME VARCHAR2(100), LAST_NAME VARCHAR2(100), "
        "REGION VARCHAR2(100), CITY VARCHAR2(100)",
    )
    with conn.cursor() as cur, (SAMPLE_DATA / "CUSTOMER_SRC_FILE_sample.csv").open(
        newline="", encoding="utf-8"
    ) as fh:
        for row in csv.DictReader(fh):
            cur.execute(
                "INSERT INTO SOURCEFILES.CUSTOMER_SRC_FILE_CSV VALUES (:1, :2, :3, :4, :5)",
                [
                    int(row["CUSTOMER_ID"]),
                    row["FIRST_NAME"],
                    row["LAST_NAME"],
                    row["REGION"],
                    row["CITY"],
                ],
            )


def _load_bdc_product_oracle(conn: Any) -> None:
    recreate_oracle_table(
        conn,
        "SOURCEFILES",
        "SRC_PRODUCT_CSV",
        "PRODUCT_ID NUMBER(12, 0), PRODUCT_NAME VARCHAR2(100), "
        "PRICE NUMBER(12, 0), PRODUCT_FAMILY VARCHAR2(100)",
    )
    with conn.cursor() as cur, (SAMPLE_DATA / "SRC_PRODUCT.csv").open(
        newline="", encoding="utf-8"
    ) as fh:
        for row in csv.DictReader(fh):
            cur.execute(
                "INSERT INTO SOURCEFILES.SRC_PRODUCT_CSV VALUES (:1, :2, :3, :4)",
                [
                    int(row["PRODUCT_ID"]),
                    row["PRODUCT_NAME"],
                    int(row["PRICE"]),
                    row["FAMILY"],
                ],
            )


def _load_adwc_sources_oracle(conn: Any) -> None:
    recreate_oracle_table(
        conn,
        "ADWC_ODI",
        "PRODUCT_DIM",
        "PRODUCT_DIM_ID NUMBER, SRC_PRODUCT_CODE NUMBER(10, 0), "
        "PRODUCT_NAME VARCHAR2(100), PRODUCT_FAMILY VARCHAR2(100), "
        "EFF_DT DATE, END_DT DATE, CYCLE_ID NUMBER, CURRENT_RECORD NUMBER(1, 0)",
    )
    recreate_oracle_table(
        conn,
        "ADWC_ODI",
        "CUST_DIM",
        "CUST_DIM_ID NUMBER(10, 0), SRC_CUST_ID NUMBER(10, 0), "
        "CUST_LAST_NAME VARCHAR2(100), CUST_FIRST_NAME VARCHAR2(100), "
        "CUST_CITY VARCHAR2(100), CUST_REGION VARCHAR2(100), "
        "EFF_DT DATE, END_DT DATE, CYCLE_ID NUMBER, CURRENT_RECORD NUMBER(1, 0)",
    )
    recreate_oracle_table(
        conn,
        "ADWC_ODI",
        "DATE_DIM",
        "DT_DIM_ID NUMBER, DT DATE, DAY_NAME VARCHAR2(36), DAY_SHORT_NAME VARCHAR2(12), "
        "BUSINESS_DAY_FLAG CHAR(1), MONTH_NUM VARCHAR2(2), MONTH_NAME VARCHAR2(36), "
        "MONTH_SHORT_NAME VARCHAR2(12), QTR_NUM VARCHAR2(1), QTR_NAME VARCHAR2(2), "
        "HALF_YR_NAME CHAR(2), YEAR_HALF_YR_NAME VARCHAR2(45), YR_QTR_NAME VARCHAR2(45), "
        "YR_NUM NUMBER, DAY_OF_WK_NUM NUMBER, DAY_OF_MONTH_NUM NUMBER, DAY_OF_YR_NUM NUMBER, "
        "WK_OF_YR_NUM NUMBER, CYCLE_ID NUMBER",
    )
    recreate_oracle_table(
        conn,
        "ADWC_ODI",
        "SALES_FACT",
        "SALES_DATE DATE, SALES_DT_DIM_ID NUMBER, CUST_DIM_ID NUMBER(10, 0), "
        "PRODUCT_DIM_ID NUMBER, SALES_QTY NUMBER(18, 2), SALES_AMOUNT NUMBER(18, 2), "
        "SALES_PRICE NUMBER(18, 6), ORDER_ID NUMBER(10, 0), ORDER_LINE_ID NUMBER(10, 0), "
        "CYCLE_ID NUMBER",
    )
    with conn.cursor() as cur:
        with (SAMPLE_DATA / "SRC_PRODUCT.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                pid = int(row["PRODUCT_ID"])
                cur.execute(
                    "INSERT INTO ADWC_ODI.PRODUCT_DIM VALUES "
                    "(:1, :2, :3, :4, DATE '2000-01-01', DATE '2999-12-31', 1, 1)",
                    [pid, pid, row["PRODUCT_NAME"], row["FAMILY"]],
                )
        with (SAMPLE_DATA / "CUSTOMER_SRC_FILE_sample.csv").open(
            newline="", encoding="utf-8"
        ) as fh:
            for row in csv.DictReader(fh):
                cid = int(row["CUSTOMER_ID"])
                cur.execute(
                    "INSERT INTO ADWC_ODI.CUST_DIM VALUES "
                    "(:1, :2, :3, :4, :5, :6, DATE '2000-01-01', DATE '2999-12-31', 1, 1)",
                    [
                        cid,
                        cid,
                        row["LAST_NAME"],
                        row["FIRST_NAME"],
                        row["CITY"],
                        row["REGION"].strip(),
                    ],
                )
        cur.execute(
            "INSERT INTO ADWC_ODI.CUST_DIM VALUES "
            "(1001, 1001, 'Lovelace', 'Ada', 'ALGERIA  8', 'AFRICA', "
            "DATE '2000-01-01', DATE '2999-12-31', 1, 1)"
        )
        cur.execute(
            "INSERT INTO ADWC_ODI.DATE_DIM VALUES "
            "(20010111, DATE '2001-01-11', 'THURSDAY', 'THU', 'Y', '01', 'JANUARY', 'JAN', "
            "'1', 'Q1', 'H1', '2001-H1', '2001-Q1', 2001, 5, 11, 11, 2, 1)"
        )
        with (SAMPLE_DATA / "ORDERS_FILE_sample.csv").open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                qty = Decimal(row["QTY"])
                amt = Decimal(row["AMOUNT"])
                price = amt / qty if amt != 0 else Decimal("0")
                cur.execute(
                    "INSERT INTO ADWC_ODI.SALES_FACT VALUES "
                    "(:1, 20010111, :2, :3, :4, :5, :6, :7, :8, 1)",
                    [
                        datetime.fromisoformat(row["ORDER_DATE"]),
                        int(row["CUSTOMER_ID"]),
                        int(row["PRODUCT_ID"]),
                        qty,
                        amt,
                        price,
                        int(row["ORDER_ID"]),
                        int(row["ORDER_LINE_NUMBER"]),
                    ],
                )


@pytest.mark.parametrize("engine", ENGINES)
def test_single_mapping_join_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "duckdb":
        with pytest.raises(AssertionError, match="ODI-GEN-007"):
            _convert_odi_fixture(
                ODI_FIXTURES / "odi_single_mapping_join.xml",
                tmp_path / "blocked",
                capsys,
                target_dialect="duckdb",
                clear_blockers=True,
            )
        dbt_dir = _convert_odi_fixture(
            ODI_FIXTURES / "odi_single_mapping_join.xml",
            tmp_path,
            capsys,
            target_dialect="duckdb",
            clear_blockers=True,
            explicit_join_cast=True,
        )
        duckdb_path = tmp_path / "single_join.duckdb"
        _load_testmodel_sources(
            duckdb_path,
            dbt_dir,
            include_metadata=True,
            include_null_keys=True,
        )
        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")

        row_count = _assert_table_parity(
            duckdb_path,
            "ogg_deployment_profile",
            "odi_single_mapping_join__ogg_deployment_profile",
        )
        assert row_count == 2
        return

    cfg = resolve_oracle_config(_require_dbt_v1)
    for variant, explicit_cast in (("native", False), ("explicit_cast", True)):
        work = tmp_path / variant
        dbt_dir = _convert_odi_fixture(
            ODI_FIXTURES / "odi_single_mapping_join.xml",
            work,
            capsys,
            target_dialect="oracle",
            clear_blockers=True,
            explicit_join_cast=explicit_cast,
        )
        with oracle_parity_session(cfg, ("TESTMODEL",)) as (conn, target_schema, target_pwd):
            _load_testmodel_sources_oracle(
                conn,
                dbt_dir,
                include_metadata=True,
                include_null_keys=True,
            )
            run_dbt_build_oracle(
                dbt_dir,
                cfg,
                target_schema,
                target_pwd,
                work / "profiles",
                error_cls=DbtBuildError,
                exclude="source:*",
            )
            row_count = _assert_table_parity_oracle(
                conn,
                target_schema,
                "ogg_deployment_profile",
                "odi_single_mapping_join__ogg_deployment_profile",
            )
            assert row_count == 2


@pytest.mark.parametrize("engine", ENGINES)
def test_pkg_single_mapping_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    dbt_dir = _convert_odi_fixture(
        ODI_FIXTURES / "odi_pkg_single_mapping.xml",
        tmp_path,
        capsys,
        target_dialect=engine,
        clear_blockers=True,
    )
    if engine == "duckdb":
        duckdb_path = tmp_path / "pkg_single.duckdb"
        _load_testmodel_sources(duckdb_path, dbt_dir, include_metadata=False)
        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")

        row_count = _assert_table_parity(
            duckdb_path,
            "ogg_deployment_profile",
            "odi_pkg_single_mapping__ogg_deployment_profile",
        )
        assert row_count == 3
        return

    with oracle_parity_session(cfg, ("TESTMODEL",)) as (conn, target_schema, target_pwd):
        _load_testmodel_sources_oracle(conn, dbt_dir, include_metadata=False)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            exclude="source:*",
        )
        row_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "ogg_deployment_profile",
            "odi_pkg_single_mapping__ogg_deployment_profile",
        )
        assert row_count == 3


@pytest.mark.parametrize("engine", ENGINES)
def test_bdc_customer_sample_csv_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    single_xml = _extract_single_mapping_xml(
        ODI_FIXTURES / "odi_etl_offload_bdc.xml",
        "MAP Load Customer Source Table from File",
        tmp_path / "bdc_customer.xml",
    )
    dbt_dir = _convert_odi_fixture(single_xml, tmp_path, capsys, target_dialect=engine)

    if engine == "duckdb":
        duckdb_path = tmp_path / "bdc_customer.duckdb"
        con = duckdb.connect(str(duckdb_path))
        try:
            con.execute("CREATE SCHEMA sourcefiles; CREATE SCHEMA dbt_target;")
            con.execute(
                f"""
                CREATE TABLE sourcefiles.customer_src_file_csv AS
                SELECT
                    CAST(CUSTOMER_ID AS DECIMAL(38, 0)) AS CUSTOMER_ID,
                    CAST(FIRST_NAME AS VARCHAR) AS FIRST_NAME,
                    CAST(LAST_NAME AS VARCHAR) AS LAST_NAME,
                    CAST(REGION AS VARCHAR) AS REGION,
                    CAST(CITY AS VARCHAR) AS CITY
                FROM read_csv(
                    '{SAMPLE_DATA / "CUSTOMER_SRC_FILE_sample.csv"}',
                    header=true,
                    all_varchar=true
                )
                """
            )
        finally:
            con.close()

        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        row_count = _assert_table_parity(duckdb_path, "customer", "odi_etl_offload_bdc__customer")
        assert row_count == 50
        return

    with oracle_parity_session(cfg, ("SOURCEFILES",)) as (conn, target_schema, target_pwd):
        _load_bdc_customer_oracle(conn)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            exclude="source:*",
        )
        row_count = _assert_table_parity_oracle(
            conn, target_schema, "customer", "odi_etl_offload_bdc__customer"
        )
        assert row_count == 50


@pytest.mark.parametrize("engine", ENGINES)
def test_bdc_product_sample_csv_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    single_xml = _extract_single_mapping_xml(
        ODI_FIXTURES / "odi_etl_offload_bdc.xml",
        "MAP Load Product Source Table from File",
        tmp_path / "bdc_product.xml",
    )
    dbt_dir = _convert_odi_fixture(single_xml, tmp_path, capsys, target_dialect=engine)

    if engine == "duckdb":
        duckdb_path = tmp_path / "bdc_product.duckdb"
        con = duckdb.connect(str(duckdb_path))
        try:
            con.execute("CREATE SCHEMA sourcefiles; CREATE SCHEMA dbt_target;")
            con.execute(
                f"""
                CREATE TABLE sourcefiles.src_product_csv AS
                SELECT
                    CAST(PRODUCT_ID AS DECIMAL(12, 0)) AS PRODUCT_ID,
                    CAST(PRODUCT_NAME AS VARCHAR) AS PRODUCT_NAME,
                    CAST(PRICE AS DECIMAL(12, 0)) AS PRICE,
                    CAST(FAMILY AS VARCHAR) AS PRODUCT_FAMILY
                FROM read_csv('{SAMPLE_DATA / "SRC_PRODUCT.csv"}', header=true, all_varchar=true)
                """
            )
        finally:
            con.close()

        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        row_count = _assert_table_parity(duckdb_path, "product", "odi_etl_offload_bdc__product")
        assert row_count == 16
        return

    with oracle_parity_session(cfg, ("SOURCEFILES",)) as (conn, target_schema, target_pwd):
        _load_bdc_product_oracle(conn)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            exclude="source:*",
        )
        row_count = _assert_table_parity_oracle(
            conn, target_schema, "product", "odi_etl_offload_bdc__product"
        )
        assert row_count == 16


@pytest.mark.parametrize("engine", ENGINES)
def test_adwc_sales_fact_analysis_sample_csv_dbt_build_parity(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    single_xml = _extract_single_mapping_xml(
        ODI_FIXTURES / "odi_adwc_sample.xml",
        "MAP Load SALES FACT ANALYSIS",
        tmp_path / "adwc_sales_fact_analysis.xml",
    )
    dbt_dir = _convert_odi_fixture(single_xml, tmp_path, capsys, target_dialect=engine)

    if engine == "duckdb":
        duckdb_path = tmp_path / "adwc_sales.duckdb"
        con = duckdb.connect(str(duckdb_path))
        try:
            con.execute("CREATE SCHEMA adwc_odi; CREATE SCHEMA dbt_target;")
            con.execute(
                f"""
                CREATE TABLE adwc_odi.product_dim AS
                SELECT
                    CAST(PRODUCT_ID AS DECIMAL(38, 10)) AS PRODUCT_DIM_ID,
                    CAST(PRODUCT_ID AS DECIMAL(10, 0)) AS SRC_PRODUCT_CODE,
                    CAST(PRODUCT_NAME AS VARCHAR(100)) AS PRODUCT_NAME,
                    CAST(FAMILY AS VARCHAR(100)) AS PRODUCT_FAMILY,
                    TIMESTAMP '2000-01-01 00:00:00' AS EFF_DT,
                    TIMESTAMP '2999-12-31 00:00:00' AS END_DT,
                    CAST(1 AS DECIMAL(38, 10)) AS CYCLE_ID,
                    CAST(1 AS DECIMAL(1, 0)) AS CURRENT_RECORD
                FROM read_csv('{SAMPLE_DATA / "SRC_PRODUCT.csv"}', header=true, all_varchar=true)
                """
            )
            con.execute(
                f"""
                CREATE TABLE adwc_odi.cust_dim AS
                SELECT
                    CAST(CUSTOMER_ID AS DECIMAL(10, 0)) AS CUST_DIM_ID,
                    CAST(CUSTOMER_ID AS DECIMAL(10, 0)) AS SRC_CUST_ID,
                    CAST(LAST_NAME AS VARCHAR(100)) AS CUST_LAST_NAME,
                    CAST(FIRST_NAME AS VARCHAR(100)) AS CUST_FIRST_NAME,
                    CAST(CITY AS VARCHAR(100)) AS CUST_CITY,
                    CAST(TRIM(REGION) AS VARCHAR(100)) AS CUST_REGION,
                    TIMESTAMP '2000-01-01 00:00:00' AS EFF_DT,
                    TIMESTAMP '2999-12-31 00:00:00' AS END_DT,
                    CAST(1 AS DECIMAL(38, 10)) AS CYCLE_ID,
                    CAST(1 AS DECIMAL(1, 0)) AS CURRENT_RECORD
                FROM read_csv(
                    '{SAMPLE_DATA / "CUSTOMER_SRC_FILE_sample.csv"}',
                    header=true,
                    all_varchar=true
                )
                UNION ALL
                SELECT
                    CAST(1001 AS DECIMAL(10, 0)),
                    CAST(1001 AS DECIMAL(10, 0)),
                    'Lovelace',
                    'Ada',
                    'ALGERIA  8',
                    'AFRICA',
                    TIMESTAMP '2000-01-01 00:00:00',
                    TIMESTAMP '2999-12-31 00:00:00',
                    CAST(1 AS DECIMAL(38, 10)),
                    CAST(1 AS DECIMAL(1, 0))
                """
            )
            con.execute(
                """
                CREATE TABLE adwc_odi.date_dim AS
                SELECT
                    CAST(20010111 AS DECIMAL(38, 10)) AS DT_DIM_ID,
                    TIMESTAMP '2001-01-11 00:00:00' AS DT,
                    CAST('THURSDAY' AS VARCHAR(36)) AS DAY_NAME,
                    CAST('THU' AS VARCHAR(12)) AS DAY_SHORT_NAME,
                    CAST('Y' AS CHAR(1)) AS BUSINESS_DAY_FLAG,
                    CAST('01' AS VARCHAR(2)) AS MONTH_NUM,
                    CAST('JANUARY' AS VARCHAR(36)) AS MONTH_NAME,
                    CAST('JAN' AS VARCHAR(12)) AS MONTH_SHORT_NAME,
                    CAST('1' AS VARCHAR(1)) AS QTR_NUM,
                    CAST('Q1' AS VARCHAR(2)) AS QTR_NAME,
                    CAST('H1' AS CHAR(2)) AS HALF_YR_NAME,
                    CAST('2001-H1' AS VARCHAR(45)) AS YEAR_HALF_YR_NAME,
                    CAST('2001-Q1' AS VARCHAR(45)) AS YR_QTR_NAME,
                    CAST(2001 AS DECIMAL(38, 0)) AS YR_NUM,
                    CAST(5 AS DECIMAL(38, 10)) AS DAY_OF_WK_NUM,
                    CAST(11 AS DECIMAL(38, 10)) AS DAY_OF_MONTH_NUM,
                    CAST(11 AS DECIMAL(38, 10)) AS DAY_OF_YR_NUM,
                    CAST(2 AS DECIMAL(38, 10)) AS WK_OF_YR_NUM,
                    CAST(1 AS DECIMAL(38, 10)) AS CYCLE_ID
                """
            )
            con.execute(
                f"""
                CREATE TABLE adwc_odi.sales_fact AS
                SELECT
                    CAST(ORDER_DATE AS TIMESTAMP) AS SALES_DATE,
                    CAST(20010111 AS DECIMAL(38, 10)) AS SALES_DT_DIM_ID,
                    CAST(CUSTOMER_ID AS DECIMAL(10, 0)) AS CUST_DIM_ID,
                    CAST(PRODUCT_ID AS DECIMAL(38, 10)) AS PRODUCT_DIM_ID,
                    CAST(QTY AS DECIMAL(18, 2)) AS SALES_QTY,
                    CAST(AMOUNT AS DECIMAL(18, 2)) AS SALES_AMOUNT,
                    CASE
                        WHEN CAST(AMOUNT AS DECIMAL(18, 2)) <> 0
                        THEN CAST(AMOUNT AS DECIMAL(18, 2)) / CAST(QTY AS DECIMAL(18, 2))
                        ELSE 0
                    END AS SALES_PRICE,
                    CAST(ORDER_ID AS DECIMAL(10, 0)) AS ORDER_ID,
                    CAST(ORDER_LINE_NUMBER AS DECIMAL(10, 0)) AS ORDER_LINE_ID,
                    CAST(1 AS DECIMAL(38, 10)) AS CYCLE_ID
                FROM read_csv(
                    '{SAMPLE_DATA / "ORDERS_FILE_sample.csv"}',
                    header=true,
                    all_varchar=true
                )
                """
            )
        finally:
            con.close()

        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        row_count = _assert_table_parity(
            duckdb_path,
            "sales_fact_analysis",
            "odi_adwc_sample__sales_fact_analysis",
        )
        assert row_count == 5
        return

    with oracle_parity_session(cfg, ("ADWC_ODI",)) as (conn, target_schema, target_pwd):
        _load_adwc_sources_oracle(conn)
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            exclude="source:*",
        )
        row_count = _assert_table_parity_oracle(
            conn,
            target_schema,
            "sales_fact_analysis",
            "odi_adwc_sample__sales_fact_analysis",
        )
        assert row_count == 5


@pytest.mark.parametrize("engine", ENGINES)
def test_negative_mutation_causes_parity_failure(
    engine: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if engine == "oracle":
        cfg = resolve_oracle_config(_require_dbt_v1)
    dbt_dir = _convert_odi_fixture(
        ODI_FIXTURES / "odi_single_mapping_join.xml",
        tmp_path,
        capsys,
        target_dialect=engine,
        clear_blockers=True,
        explicit_join_cast=True,
    )

    mart_path = dbt_dir / "models/marts/copy_of_first_folder/ogg_deployment_profile.sql"
    num_type = "number(19, 0)" if engine == "oracle" else "decimal(19, 0)"

    mart_sql = mart_path.read_text(encoding="utf-8")
    mut_mart = mart_sql.replace(
        f"cast(ogg_deployment_history__i_deployment_history as {num_type})",
        f"cast(round(ogg_deployment_history__i_deployment_history + 0.6) as {num_type})",
    )
    assert mut_mart != mart_sql
    mart_path.write_text(mut_mart, encoding="utf-8")
    expected_err = "I_DEPLOYMENT_PROFILE"

    if engine == "duckdb":
        duckdb_path = tmp_path / "mut_rounding.duckdb"
        _load_testmodel_sources(
            duckdb_path,
            dbt_dir,
            include_metadata=True,
            include_null_keys=True,
        )
        _run_dbt_build(dbt_dir, duckdb_path, tmp_path / "profiles")
        with pytest.raises(AssertionError, match=expected_err):
            _assert_table_parity(
                duckdb_path,
                "ogg_deployment_profile",
                "odi_single_mapping_join__ogg_deployment_profile",
            )
        return

    with oracle_parity_session(cfg, ("TESTMODEL",)) as (conn, target_schema, target_pwd):
        _load_testmodel_sources_oracle(
            conn,
            dbt_dir,
            include_metadata=True,
            include_null_keys=True,
        )
        run_dbt_build_oracle(
            dbt_dir,
            cfg,
            target_schema,
            target_pwd,
            tmp_path / "profiles",
            error_cls=DbtBuildError,
            exclude="source:*",
        )
        with pytest.raises(AssertionError, match=expected_err):
            _assert_table_parity_oracle(
                conn,
                target_schema,
                "ogg_deployment_profile",
                "odi_single_mapping_join__ogg_deployment_profile",
            )
