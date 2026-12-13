from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    merge_equivalent_files,
    merge_with_existing_project_files,
    write_emitted_files,
)
from inf2dbt.convert.deterministic import (
    emit_project_scaffolding,
    merge_schema_yml_files,
)
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult, EmittedFile
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel, SelectorSpec
from inf2dbt.state.ledger import StateLedger


def _make_infa_pair(
    suffix: str,
    *,
    folder: str = "FIN",
    source_system: str = "erp",
) -> tuple[HierarchyProposal, MappingIR, EmittedFile]:
    wf_name = f"wf_load_{suffix}"
    map_name = f"m_load_{suffix}"
    src_tbl = f"SRC_{suffix.upper()}"
    model_name = f"dim_{suffix}"
    stg_name = f"stg_{source_system}__{src_tbl.lower()}"

    mapping = MappingIR(
        artifact_id=f"{folder}/{map_name}",
        folder_name=folder,
        mapping_name=map_name,
        source_file=f"{map_name}.xml",
        source_sha256="b" * 64,
        nodes=[
            NodeIR(
                instance_name=src_tbl,
                transformation_name=src_tbl,
                node_type="Source Definition",
                ports=[
                    PortIR(
                        name="ID",
                        datatype="integer",
                        port_type="OUTPUT",
                        nullable="NOTNULL",
                        key_type="PRIMARY KEY",
                    ),
                    PortIR(name="LABEL", datatype="string", precision=64, port_type="OUTPUT"),
                ],
            )
        ],
        resolved_params={f"$$P_{suffix.upper()}": f"val_{suffix}"},
    )
    proposal = HierarchyProposal(
        proposal_id=f"prop_{wf_name}",
        workflow_name=wf_name,
        folder_name=folder,
        approval_status="APPROVED",
        models=[
            ProposedModel(
                model_name=stg_name,
                layer="staging",
                relative_path=Path(f"models/staging/{source_system}/{stg_name}.sql"),
                materialization="view",
                source_mapping=map_name,
                source_system=source_system,
                source_table=src_tbl,
            ),
            ProposedModel(
                model_name=model_name,
                layer="marts",
                relative_path=Path(f"models/marts/{folder.lower()}/{model_name}.sql"),
                materialization="table",
                source_mapping=map_name,
                upstream_refs=[stg_name],
            ),
        ],
        selectors=[
            SelectorSpec(
                name=wf_name,
                description=f"Selector for {wf_name}",
                definition={"method": "tag", "value": wf_name},
            )
        ],
    )
    schema_rel = Path(f"models/marts/{folder.lower()}/_{folder.lower()}__models.yml")
    schema_body = yaml.safe_dump(
        {
            "version": 2,
            "models": [
                {
                    "name": model_name,
                    "description": f"Migrated from {folder}/{map_name}.",
                    "columns": [{"name": "id", "data_type": "integer"}],
                }
            ],
        },
        sort_keys=False,
        allow_unicode=True,
    )
    schema_file = EmittedFile(
        relative_path=schema_rel,
        content=attach_provenance_header(
            schema_rel,
            schema_body,
            folder=folder,
            workflow=wf_name,
            mapping=map_name,
            engine="deterministic",
            source_sha256="b" * 64,
        ),
        file_kind="schema_yml",
    )
    return proposal, mapping, schema_file


def test_ledger_creates_secondary_indexes_on_fresh_and_legacy_db(tmp_path: Path) -> None:
    expected_indexes = {
        "idx_runs_command_started",
        "idx_runs_started",
        "idx_source_artifacts_artifact",
        "idx_assessments_run_route",
        "idx_proposals_proposal_id",
        "idx_proposals_approval_run",
        "idx_conversions_artifact",
        "idx_conversions_artifact_created",
        "idx_diagnostics_run_sev",
        "idx_diagnostics_sev",
        "idx_reconciliations_model",
        "idx_reconciliations_model_tier_created",
        "idx_gate_verdicts_run_cmd",
        "idx_gate_verdicts_cmd_subj_gate",
        "idx_decisions_kind_payload",
        "idx_run_evidence_dir",
    }

    with StateLedger(tmp_path / "fresh.db") as ledger:
        idx_names = {
            r["name"]
            for r in ledger._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
    assert expected_indexes <= idx_names

    legacy_db = tmp_path / "legacy.db"
    con = sqlite3.connect(str(legacy_db))
    con.executescript(
        """
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY, command TEXT NOT NULL,
            started_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'RUNNING'
        );
        CREATE TABLE proposals (
            run_id TEXT NOT NULL, proposal_id TEXT NOT NULL, workflow_name TEXT NOT NULL,
            proposal_json TEXT NOT NULL, approval_status TEXT NOT NULL DEFAULT 'PROPOSED',
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY (run_id, proposal_id)
        );
        """
    )
    con.commit()
    con.close()

    with StateLedger(legacy_db) as ledger:
        idx_legacy = {
            r["name"]
            for r in ledger._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
    assert expected_indexes <= idx_legacy


def test_ledger_latest_queries_use_indexed_cte_plans_and_exact_results(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "ledger.db") as ledger:
        r1 = ledger.start_run("convert")
        ledger.record_conversion(
            r1,
            ConversionResult(
                artifact_id="FIN/m_a",
                engine_name="deterministic",
                status="PARTIAL",
                files=[
                    EmittedFile(
                        relative_path=Path("a.sql"), content="select 1", file_kind="sql_model"
                    )
                ],
            ),
            attempt=1,
        )
        ledger.record_conversion(
            r1,
            ConversionResult(
                artifact_id="FIN/m_a",
                engine_name="hybrid",
                status="CONVERTED",
                files=[
                    EmittedFile(
                        relative_path=Path("a.sql"), content="select 1", file_kind="sql_model"
                    )
                ],
            ),
            attempt=2,
        )
        r2 = ledger.start_run("convert")
        ledger.record_conversion(
            r2,
            ConversionResult(
                artifact_id="FIN/m_b",
                engine_name="deterministic",
                status="FAILED",
                files=[],
            ),
            attempt=1,
        )

        v1 = ledger.start_run("validate")
        ledger.record_gate_verdict(
            v1, command="validate", subject="project", gate="overall", verdict="FAIL"
        )
        v2 = ledger.start_run("validate")
        ledger.record_gate_verdict(
            v2, command="validate", subject="project", gate="overall", verdict="PASS"
        )

        p_a, _, _ = _make_infa_pair("a")
        pr1 = ledger.start_run("propose")
        ledger.record_proposal(
            pr1, p_a.model_copy(update={"approval_status": "PROPOSED"}), proposal_id="prop_a"
        )
        pr2 = ledger.start_run("propose")
        ledger.record_proposal(
            pr2, p_a.model_copy(update={"approval_status": "APPROVED"}), proposal_id="prop_a"
        )

        convs = {c["artifact_id"]: c for c in ledger._latest_conversions()}
        assert convs["FIN/m_a"]["status"] == "CONVERTED"
        assert convs["FIN/m_a"]["attempt"] == 2
        assert convs["FIN/m_b"]["status"] == "FAILED"

        gates = {(g["subject"], g["gate"]): g for g in ledger.latest_gate_verdicts("validate")}
        assert gates[("project", "overall")]["verdict"] == "PASS"
        assert gates[("project", "overall")]["run_id"] == v2

        props = {p["proposal_id"]: p for p in ledger.latest_proposals()}
        assert props["prop_a"]["approval_status"] == "APPROVED"
        assert props["prop_a"]["run_id"] == pr2

        for sql, params, expected_idx in [
            (
                """
                WITH ranked AS (
                    SELECT c.run_id, c.artifact_id,
                           ROW_NUMBER() OVER (
                               PARTITION BY c.artifact_id
                               ORDER BY COALESCE(r.rowid, 0) DESC, c.attempt DESC, c.rowid DESC
                           ) AS rn
                    FROM conversions c LEFT JOIN runs r ON r.run_id = c.run_id
                )
                SELECT run_id, artifact_id FROM ranked WHERE rn = 1 ORDER BY artifact_id
                """,
                (),
                "idx_conversions_artifact",
            ),
            (
                """
                WITH ranked AS (
                    SELECT subject, gate, verdict, run_id, recorded_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY subject, gate
                               ORDER BY recorded_at DESC, rowid DESC
                           ) AS rn
                    FROM gate_verdicts WHERE command = ?
                )
                SELECT subject, gate, verdict, run_id, recorded_at
                FROM ranked WHERE rn = 1 ORDER BY subject, gate
                """,
                ("validate",),
                "idx_gate_verdicts_cmd_subj_gate",
            ),
            (
                """
                WITH latest AS (
                    SELECT MAX(rowid) AS max_rowid FROM proposals GROUP BY proposal_id
                )
                SELECT p.* FROM proposals p INNER JOIN latest l ON p.rowid = l.max_rowid
                """,
                (),
                "idx_proposals_proposal_id",
            ),
        ]:
            details = [
                str(r["detail"])
                for r in ledger._conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()
            ]
            joined = "\n".join(details)
            assert "CORRELATED" not in joined.upper(), joined
            assert expected_idx in joined, joined


def test_infa_scaffolding_and_schema_merge_are_byte_identical_across_orders() -> None:
    p_z, m_z, s_z = _make_infa_pair("zeta")
    p_a, m_a, s_a = _make_infa_pair("alpha")
    p_m, m_m, s_m = _make_infa_pair("mid")
    cfg = ProjectConfig(target_dialect="oracle")

    def _build(order: list[tuple[HierarchyProposal, MappingIR, EmittedFile]]) -> dict[Path, str]:
        props = [item[0] for item in order]
        maps = [item[1] for item in order]
        schemas = [item[2] for item in order]
        scaff = emit_project_scaffolding(
            props, maps, target_dialect="oracle", project_config=cfg
        )
        merged = merge_schema_yml_files(scaff + schemas)
        return {ef.relative_path: ef.content for ef in merged}

    out_zam = _build([(p_z, m_z, s_z), (p_a, m_a, s_a), (p_m, m_m, s_m)])
    out_mza = _build([(p_m, m_m, s_m), (p_z, m_z, s_z), (p_a, m_a, s_a)])
    out_amz = _build([(p_a, m_a, s_a), (p_m, m_m, s_m), (p_z, m_z, s_z)])

    assert set(out_zam) == set(out_mza) == set(out_amz)
    for rel in (
        Path("dbt_project.yml"),
        Path("selectors.yml"),
        Path("models/staging/erp/_erp__sources.yml"),
        Path("models/marts/fin/_fin__models.yml"),
    ):
        assert out_zam[rel] == out_mza[rel], f"{rel} differed between ZAM and MZA"
        assert out_zam[rel] == out_amz[rel], f"{rel} differed between ZAM and AMZ"

    sel_doc = yaml.safe_load(out_zam[Path("selectors.yml")])
    assert [s["name"] for s in sel_doc["selectors"]] == [
        "wf_load_alpha",
        "wf_load_mid",
        "wf_load_zeta",
    ]
    src_doc = yaml.safe_load(out_zam[Path("models/staging/erp/_erp__sources.yml")])
    assert [t["name"] for t in src_doc["sources"][0]["tables"]] == [
        "src_alpha",
        "src_mid",
        "src_zeta",
    ]
    mod_doc = yaml.safe_load(out_zam[Path("models/marts/fin/_fin__models.yml")])
    assert [m["name"] for m in mod_doc["models"]] == ["dim_alpha", "dim_mid", "dim_zeta"]


def test_infa_multi_wave_disk_merge_is_byte_identical_across_orders(tmp_path: Path) -> None:
    items = {
        "zeta": _make_infa_pair("zeta"),
        "alpha": _make_infa_pair("alpha"),
        "mid": _make_infa_pair("mid"),
    }
    cfg = ProjectConfig(target_dialect="oracle")

    def _run_waves(root: Path, order: tuple[str, ...]) -> None:
        for key in order:
            prop, mapping, schema_file = items[key]
            scaff = emit_project_scaffolding(
                [prop], [mapping], target_dialect="oracle", project_config=cfg
            )
            batch = {ef.relative_path: ef for ef in scaff + [schema_file]}
            merged, diags = merge_with_existing_project_files(root, batch)
            assert not diags
            write_emitted_files(root, list(merged.values()))

    dir_zam = tmp_path / "zam"
    dir_mza = tmp_path / "mza"
    _run_waves(dir_zam, ("zeta", "alpha", "mid"))
    _run_waves(dir_mza, ("mid", "zeta", "alpha"))

    for rel in (
        Path("dbt_project.yml"),
        Path("selectors.yml"),
        Path("models/staging/erp/_erp__sources.yml"),
        Path("models/marts/fin/_fin__models.yml"),
    ):
        assert (dir_zam / rel).read_bytes() == (dir_mza / rel).read_bytes(), (
            f"Multi-wave merged {rel} differed between Z->A->M and M->Z->A"
        )

    rel_sql = Path("models/staging/erp/stg_shared.sql")
    ef_z = EmittedFile(
        relative_path=rel_sql,
        content=attach_provenance_header(
            rel_sql,
            '{{ config(materialized="view", tags=["wf_zeta"]) }}\nselect 1 as id\n',
            folder="FIN",
            workflow="wf_zeta",
        ),
        file_kind="sql_model",
    )
    ef_a = EmittedFile(
        relative_path=rel_sql,
        content=attach_provenance_header(
            rel_sql,
            '{{ config(materialized="view", tags=["wf_alpha"]) }}\nselect 1 as id\n',
            folder="FIN",
            workflow="wf_alpha",
        ),
        file_kind="sql_model",
    )
    m_za = merge_equivalent_files(ef_z, ef_a)
    m_az = merge_equivalent_files(ef_a, ef_z)
    assert m_za is not None and m_az is not None
    assert m_za.content == m_az.content
    assert 'tags=["wf_alpha", "wf_zeta"]' in m_za.content


def test_infa_cli_multi_wave_convert_is_byte_identical_across_orders(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    employees_numeric_key_xml_path: Path,
) -> None:
    fixtures_dir = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"
    comp_xml = fixtures_dir / "hhs_comptime.xml"

    ir1, ir2 = tmp_path / "ir1", tmp_path / "ir2"
    prop1, prop2 = tmp_path / "prop1", tmp_path / "prop2"
    db = tmp_path / "state.db"

    for xml, ir_dir, prop_dir in (
        (employees_numeric_key_xml_path, ir1, prop1),
        (comp_xml, ir2, prop2),
    ):
        assert (
            main(
                [
                    "ingest",
                    "--input",
                    str(xml),
                    "--out-ir",
                    str(ir_dir),
                    "--state-db",
                    str(db),
                ]
            )
            == 0
        )
        assert (
            main(
                [
                    "propose",
                    "--ir-dir",
                    str(ir_dir),
                    "--out-proposal",
                    str(prop_dir),
                    "--state-db",
                    str(db),
                ]
            )
            == 0
        )
        for pf in sorted(prop_dir.glob("*.yml")):
            approve_proposal_file(pf)
    capsys.readouterr()

    def _run_two_waves(dbt_dir: Path, order: list[tuple[Path, Path]]) -> None:
        for prop_dir, ir_dir in order:
            main(
                [
                    "convert",
                    "--proposal",
                    str(prop_dir),
                    "--ir-dir",
                    str(ir_dir),
                    "--target-dialect",
                    "oracle",
                    "--dbt-dir",
                    str(dbt_dir),
                    "--state-db",
                    str(db),
                ]
            )
            capsys.readouterr()

    dbt_12 = tmp_path / "dbt_12"
    dbt_21 = tmp_path / "dbt_21"
    _run_two_waves(dbt_12, [(prop1, ir1), (prop2, ir2)])
    _run_two_waves(dbt_21, [(prop2, ir2), (prop1, ir1)])

    assert (dbt_12 / "selectors.yml").read_bytes() == (dbt_21 / "selectors.yml").read_bytes()
    assert (dbt_12 / "dbt_project.yml").read_bytes() == (dbt_21 / "dbt_project.yml").read_bytes()

