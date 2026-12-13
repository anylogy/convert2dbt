from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
import sqlglot
import toon_format
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.deterministic import _sql_ident
from inf2dbt.convert.expr_translator import strip_jinja_for_sqlglot
from inf2dbt.ingest.splitter import load_ir_directory
from inf2dbt.propose.hierarchy_planner import load_proposals
from inf2dbt.state.ledger import StateLedger

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "informatica"

TARGET_FIXTURES = [
    "wf_m_employees_load.XML",
    "hhs_comptime.xml",
    "hhs_pay_calendar.xml",
    "hhs_ehrp2biis_update.xml",
]


def _strip_jinja(sql: str) -> str:
    return strip_jinja_for_sqlglot(re.sub(r"\{\{\s*this\s*\}\}", "this_relation", sql))


@pytest.mark.parametrize("target_dialect", ["postgres", "duckdb"])
def test_end_to_end_ingest_propose_convert_four_fixtures(
    target_dialect: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fixture_paths = [FIXTURES_DIR / name for name in TARGET_FIXTURES]
    for fp in fixture_paths:
        assert fp.is_file(), f"Missing fixture: {fp}"

    ir_dir = tmp_path / "ir"
    proposals_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / f"dbt_{target_dialect}"
    state_db = tmp_path / "state.db"

    rc_ingest = main(
        [
            "ingest",
            "--input",
            *[str(p) for p in fixture_paths],
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_ingest == 0
    ingest_decoded = toon_format.decode(capsys.readouterr().out)
    assert ingest_decoded["files_parsed"] == 4
    assert ingest_decoded["workflows_count"] == 4
    assert ingest_decoded["mappings_count"] == 9

    rc_propose = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_propose == 0
    propose_decoded = toon_format.decode(capsys.readouterr().out)
    assert len(propose_decoded["proposals"]) == 4

    for proposal_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(proposal_file)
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
            "--schema-freeze",
            "true",
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    convert_decoded = toon_format.decode(capsys.readouterr().out)
    assert convert_decoded["cosmos_dags_emitted"] == 4
    assert convert_decoded["files_written"] > 20
    statuses = {row["artifact_id"]: row["status"] for row in convert_decoded["conversions"]}
    blocked = {
        "Conversion_From_Infa/m_employees_load",
        "EHRP2BIIS/m_EHRP2BIIS_UPDATE",
        "Pay_Calendar/m_Pay_Calendar_Reset_Pay_Calendar",
        "Pay_Calendar/m_Pay_Calendar_Set_Pay_Calendar",
    }
    assert {a for a, st in statuses.items() if st == "PARTIAL"} == blocked
    assert all(st == "CONVERTED" for a, st in statuses.items() if a not in blocked)
    assert rc_convert == 1
    assert convert_decoded["status"] == "FAIL"

    sql_files = [
        p
        for p in sorted(dbt_dir.rglob("*.sql"))
        if not {"macros", "snapshots", "vendor"} & set(p.parts)
    ]
    assert len(sql_files) >= 15
    for sf in sql_files:
        stripped = _strip_jinja(sf.read_text(encoding="utf-8"))
        parsed = sqlglot.parse_one(stripped, read=target_dialect)
        assert parsed is not None

    mappings, _ = load_ir_directory(ir_dir)
    mappings_by_name = {m.mapping_name: m for m in mappings}
    proposals = load_proposals(proposals_dir)

    mart_checked = 0
    for prop in proposals:
        for pm in prop.models:
            if pm.layer != "marts":
                continue
            mart_checked += 1
            m_ir = mappings_by_name[pm.source_mapping]
            tgt_node = next(
                n for n in m_ir.nodes if n.instance_name == pm.target_instance
            )
            expected_cols = [_sql_ident(tf.name) for tf in tgt_node.ports]

            sql_path = dbt_dir / pm.relative_path
            assert sql_path.is_file(), f"Missing emitted mart SQL: {sql_path}"
            parsed_mart = sqlglot.parse_one(
                _strip_jinja(sql_path.read_text(encoding="utf-8")),
                read=target_dialect,
            )
            actual_cols = [sel.alias_or_name.lower() for sel in parsed_mart.selects]
            assert actual_cols == expected_cols, (
                f"Schema-freeze mismatch on {pm.model_name}: "
                f"actual={actual_cols[:10]} != expected={expected_cols[:10]}"
            )

            schema_yml = sql_path.parent / f"_{sql_path.parent.name}__models.yml"
            doc = yaml.safe_load(schema_yml.read_text(encoding="utf-8"))
            model_spec = next(m for m in doc["models"] if m["name"] == pm.model_name)
            assert model_spec["config"]["contract"]["enforced"] is True
            assert [c["name"] for c in model_spec["columns"]] == expected_cols

    assert mart_checked == 8

    yml_files = sorted(dbt_dir.rglob("*.yml"))
    assert len(yml_files) >= 10
    for yf in yml_files:
        loaded_yml = yaml.safe_load(yf.read_text(encoding="utf-8"))
        assert isinstance(loaded_yml, dict)

    assert (dbt_dir / "offload" / "wf_comptime_offload.yml").is_file()
    assert (dbt_dir / "offload" / "wf_pay_calendar_offload.yml").is_file()

    dag_dir = dbt_dir / "airflow" / "dags"
    dag_files = sorted(dag_dir.glob("dag_*.py"))
    assert len(dag_files) == 4
    blocked_wfs = {
        "dag_wf_ehrp2biis_update.py",
        "dag_wf_pay_calendar.py",
        "dag_wf_m_employees_load.py",
    }
    for df in dag_files:
        src = df.read_text(encoding="utf-8")
        ast.parse(src, filename=str(df))
        assert "schedule=None" in src
        if df.name in blocked_wfs:
            assert "informatica_fail_closed_guard" in src
            continue
        assert "ExecutionMode.LOCAL" in src
        assert "LoadMode.DBT_MANIFEST" in src
        assert "manifest_path=_dbt_manifest_slice(" in src
        assert "manifest.json" not in src

    with StateLedger(state_db) as ledger:
        assert len(ledger.list_proposals()) == 4
        assert len(ledger.list_conversions()) == 5
