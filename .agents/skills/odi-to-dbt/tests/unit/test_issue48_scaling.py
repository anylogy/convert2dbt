from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
import yaml

import odi2dbt.cli as odi_cli
import odi2dbt.validate.static_validator as static_val
from odi2dbt.cli import _merge_shared_yaml, main
from odi2dbt.convert.dbt_emitter import build_dbt_project_scaffold_files
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.state.ledger import StateLedger
from odi2dbt.validate.dbt_validator import DbtValidationReport, validate_dbt_compile
from odi2dbt.validate.offline_sql import run_offline_explain

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true"},
)


def _make_mapping(
    name: str,
    *,
    folder: str = "DW",
    source_model: str = "RAW",
    source_table: str | None = None,
    target_table: str | None = None,
    resolved_vars: dict[str, str] | None = None,
    deploy_props: dict[str, str] | None = None,
) -> MappingIR:
    src = source_table or f"SRC_{name}"
    tgt = target_table or f"DIM_{name}"
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        mapping_name=name,
        resolved_vars=resolved_vars or {},
        deploy_props=deploy_props or {},
        components=[
            ComponentIR(
                comp_id="1",
                name=src,
                comp_type="DATASTORE",
                role="SOURCE",
                model_name=source_model,
                table_name=src,
                attributes=[
                    AttributeIR(attr_id="s1", name="ID", datatype="NUMBER", length=10, is_pk=True),
                    AttributeIR(attr_id="s2", name="LABEL", datatype="VARCHAR2", length=64),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name=tgt,
                comp_type="DATASTORE",
                role="TARGET",
                model_name=folder,
                table_name=tgt,
                attributes=[
                    AttributeIR(
                        attr_id="t1",
                        name="ID",
                        datatype="NUMBER",
                        length=10,
                        is_pk=True,
                        nullable=False,
                        expression=f"{src}.ID",
                    ),
                    AttributeIR(
                        attr_id="t2",
                        name="LABEL",
                        datatype="VARCHAR2",
                        length=64,
                        expression=f"{src}.LABEL",
                    ),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp=src, from_cp="O", to_comp=tgt, to_cp="I")],
    )


def _setup_workspace(
    tmp_path: Path,
    mappings: list[MappingIR],
    *,
    target_dialect: str = "duckdb",
) -> dict[str, Any]:
    ir_dir = tmp_path / "ir"
    maps_dir = ir_dir / "mappings"
    pkgs_dir = ir_dir / "packages"
    maps_dir.mkdir(parents=True)
    pkgs_dir.mkdir(parents=True)
    prop_dir = tmp_path / "proposals"
    prop_dir.mkdir(parents=True)
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    from signing_helpers import sign_proposal

    manifest_files: list[str] = []
    prop_paths: dict[str, Path] = {}
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}_{m.mapping_name.lower()}.json"
        (maps_dir / fname).write_text(m.model_dump_json(indent=2), encoding="utf-8")
        manifest_files.append(fname)
        prop = sign_proposal(build_hierarchy_proposal(m, target_dialect=target_dialect), mapping=m)
        pf = prop_dir / f"{m.folder_name.lower()}__{m.mapping_name.lower()}.yml"
        pf.write_text(prop.to_yaml(), encoding="utf-8")
        prop_paths[m.mapping_name] = pf

    manifest = CorpusManifest(
        run_id="run_test",
        files_parsed=len(mappings),
        files_rejected=0,
        mappings=manifest_files,
        reusable_mappings=[],
        packages=[],
    )
    (ir_dir / "manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
    return {
        "ir": ir_dir,
        "prop": prop_dir,
        "prop_paths": prop_paths,
        "dbt": dbt_dir,
        "state": state_db,
    }


def _run_convert(
    proposal_path: Path,
    ir_dir: Path,
    dbt_dir: Path,
    state_db: Path,
    capsys: pytest.CaptureFixture[str],
    *extra: str,
) -> tuple[int, dict[str, Any]]:
    rc = main(
        [
            "convert",
            "--proposal",
            str(proposal_path),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--packages-mode",
            "local",
            "--state-db",
            str(state_db),
            "--format",
            "json",
            *extra,
        ]
    )
    out = capsys.readouterr().out
    return rc, json.loads(out) if out.strip() else {}


def test_ledger_creates_secondary_indexes_on_fresh_and_legacy_db(tmp_path: Path) -> None:
    expected_indexes = {
        "idx_runs_command_started",
        "idx_runs_started",
        "idx_source_artifacts_artifact",
        "idx_assessments_run_route",
        "idx_proposals_proposal_id",
        "idx_proposals_approval_run",
        "idx_proposals_artifact",
        "idx_conversions_artifact",
        "idx_conversions_artifact_created",
        "idx_diagnostics_run_sev",
        "idx_diagnostics_sev",
        "idx_reconciliations_model",
        "idx_reconciliations_model_tier_rec",
        "idx_gate_verdicts_run_cmd",
        "idx_gate_verdicts_cmd_subj_gate",
        "idx_decisions_kind_payload",
        "idx_run_evidence_dir",
    }

    fresh_db = tmp_path / "fresh.db"
    with StateLedger(fresh_db) as ledger:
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
        CREATE TABLE runs (run_id TEXT PRIMARY KEY, command TEXT NOT NULL, started_at TEXT NOT NULL);
        CREATE TABLE proposals (
            run_id TEXT NOT NULL, proposal_id TEXT NOT NULL, artifact_id TEXT NOT NULL,
            proposal_path TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
            PRIMARY KEY (run_id, proposal_id)
        );
        CREATE TABLE conversions (
            run_id TEXT NOT NULL, artifact_id TEXT NOT NULL, attempt INTEGER NOT NULL,
            engine_name TEXT NOT NULL, status TEXT NOT NULL, files_json TEXT,
            PRIMARY KEY (run_id, artifact_id, attempt)
        );
        """
    )
    con.commit()
    con.close()

    with StateLedger(legacy_db) as ledger:
        idx_names_legacy = {
            r["name"]
            for r in ledger._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
    assert expected_indexes <= idx_names_legacy


def test_ledger_latest_queries_use_indexed_cte_plans_and_return_exact_latest_rows(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "ledger.db"
    with StateLedger(db_path) as ledger:
        r1 = ledger.start_run("convert")
        ledger.record_conversion(
            r1, artifact_id="DW/MAP_A", attempt=1, engine_name="deterministic", status="PARTIAL", files=["a.sql"]
        )
        ledger.record_conversion(
            r1, artifact_id="DW/MAP_A", attempt=2, engine_name="hybrid-llm", status="CONVERTED", files=["a.sql"]
        )
        ledger.record_conversion(
            r1, artifact_id="DW/MAP_B", attempt=1, engine_name="deterministic", status="CONVERTED", files=["b.sql"]
        )
        r2 = ledger.start_run("convert")
        ledger.record_conversion(
            r2, artifact_id="DW/MAP_B", attempt=1, engine_name="deterministic", status="FAILED", files=["b.sql"]
        )

        v1 = ledger.start_run("validate")
        ledger.record_gate_verdict(v1, command="validate", subject="project", gate="static", verdict="FAIL")
        ledger.record_gate_verdict(v1, command="validate", subject="project", gate="overall", verdict="FAIL")
        v2 = ledger.start_run("validate")
        ledger.record_gate_verdict(v2, command="validate", subject="project", gate="static", verdict="PASS")
        ledger.record_gate_verdict(v2, command="validate", subject="project", gate="overall", verdict="PASS")

        rec1 = ledger.start_run("reconcile")
        ledger.record_reconciliation(rec1, model_name="dim_a", tier="count", verdict="FAIL")
        rec2 = ledger.start_run("reconcile")
        ledger.record_reconciliation(rec2, model_name="dim_a", tier="count", verdict="PASS")

        p1 = ledger.start_run("propose")
        ledger.record_proposal(p1, proposal_id="prop_a", artifact_id="DW/MAP_A", proposal_path="a.yml", status="PROPOSED")
        p2 = ledger.start_run("propose")
        ledger.record_proposal(p2, proposal_id="prop_a", artifact_id="DW/MAP_A", proposal_path="a.yml", status="APPROVED")

        conv_by_aid = {row["artifact_id"]: row for row in ledger.latest_conversion_statuses()}
        assert set(conv_by_aid) == {"DW/MAP_A", "DW/MAP_B"}
        assert conv_by_aid["DW/MAP_A"]["status"] == "CONVERTED"
        assert conv_by_aid["DW/MAP_A"]["run_id"] == r1
        assert conv_by_aid["DW/MAP_B"]["status"] == "FAILED"
        assert conv_by_aid["DW/MAP_B"]["run_id"] == r2

        gates = {(row["subject"], row["gate"]): row for row in ledger.latest_gate_verdicts("validate")}
        assert gates[("project", "static")]["verdict"] == "PASS"
        assert gates[("project", "static")]["run_id"] == v2
        assert gates[("project", "overall")]["verdict"] == "PASS"

        recs = {(row["model_name"], row["tier"]): row for row in ledger.latest_reconcile_verdicts()}
        assert recs[("dim_a", "count")]["verdict"] == "PASS"
        assert recs[("dim_a", "count")]["run_id"] == rec2

        props = {row["proposal_id"]: row for row in ledger.latest_proposals()}
        assert props["prop_a"]["status"] == "APPROVED"
        assert props["prop_a"]["run_id"] == p2

        plan_checks = [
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
                WITH ranked AS (
                    SELECT model_name, tier, verdict,
                           ROW_NUMBER() OVER (
                               PARTITION BY model_name, tier
                               ORDER BY recorded_at DESC, rowid DESC
                           ) AS rn
                    FROM reconciliations
                )
                SELECT model_name, tier, verdict FROM ranked WHERE rn = 1 ORDER BY model_name, tier
                """,
                (),
                "idx_reconciliations_model_tier_rec",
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
        ]
        for sql, params, expected_idx in plan_checks:
            details = [
                str(r["detail"])
                for r in ledger._conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()
            ]
            joined = "\n".join(details)
            assert "CORRELATED" not in joined.upper(), joined
            assert expected_idx in joined, joined


def test_single_mapping_convert_does_not_reconvert_sibling_proposals(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mappings = [
        _make_mapping(f"MAP_{ch}", resolved_vars={f"#PRJ.VAR_{ch}": f"val_{ch}"})
        for ch in ("A", "B", "C", "D", "E")
    ]
    ws = _setup_workspace(tmp_path, mappings)

    converted_ids: list[str] = []
    real_convert = DeterministicOdiEngine.convert

    def _spy_convert(self: DeterministicOdiEngine, mapping_ir: MappingIR, proposal: Any, config: Any) -> ConversionResult:
        converted_ids.append(mapping_ir.artifact_id)
        return real_convert(self, mapping_ir, proposal, config)

    monkeypatch.setattr(DeterministicOdiEngine, "convert", _spy_convert)

    rc1, _ = _run_convert(ws["prop_paths"]["MAP_C"], ws["ir"], ws["dbt"], ws["state"], capsys)
    assert rc1 == 0
    assert converted_ids == ["DW/MAP_C"]
    assert (ws["dbt"] / "models" / "marts" / "dw" / "dim_map_c.sql").is_file()
    assert not (ws["dbt"] / "models" / "marts" / "dw" / "dim_map_a.sql").exists()

    converted_ids.clear()
    rc2, _ = _run_convert(ws["prop_paths"]["MAP_A"], ws["ir"], ws["dbt"], ws["state"], capsys)
    assert rc2 == 0
    assert converted_ids == ["DW/MAP_A"]

    sources_doc = yaml.safe_load(
        (ws["dbt"] / "models" / "staging" / "raw" / "_raw__sources.yml").read_text(encoding="utf-8")
    )
    assert [t["name"] for t in sources_doc["sources"][0]["tables"]] == ["src_map_a", "src_map_c"]

    models_doc = yaml.safe_load(
        (ws["dbt"] / "models" / "marts" / "dw" / "_dw__models.yml").read_text(encoding="utf-8")
    )
    assert [m["name"] for m in models_doc["models"]] == ["dim_map_a", "dim_map_c"]

    selectors_doc = yaml.safe_load((ws["dbt"] / "selectors.yml").read_text(encoding="utf-8"))
    assert [s["name"] for s in selectors_doc["selectors"]] == ["map_a", "map_c"]

    proj_doc = yaml.safe_load((ws["dbt"] / "dbt_project.yml").read_text(encoding="utf-8"))
    assert proj_doc["vars"] == {"prj_var_a": "val_A", "prj_var_c": "val_C"}


def test_hybrid_fix_loop_validates_and_compiles_only_changed_mapping(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sib1 = _make_mapping("MAP_SIB1")
    sib2 = _make_mapping("MAP_SIB2")
    hyb = _make_mapping(
        "MAP_HYB",
        deploy_props={"HYBRID_TRIGGER": "<%=odiRef.getOption('MODE')%>"},
    )
    ws = _setup_workspace(tmp_path, [sib1, sib2, hyb])

    rc_s1, _ = _run_convert(ws["prop_paths"]["MAP_SIB1"], ws["ir"], ws["dbt"], ws["state"], capsys)
    rc_s2, _ = _run_convert(ws["prop_paths"]["MAP_SIB2"], ws["ir"], ws["dbt"], ws["state"], capsys)
    assert rc_s1 == 0 and rc_s2 == 0
    (ws["dbt"] / "models" / "marts" / "dw" / "dim_map_sib1.sql").write_text(
        "select broken_col from {{ ref('does_not_exist') }} -- TODO(odi2dbt): broken sibling\n",
        encoding="utf-8",
    )

    class _OneShotFixEngine:
        name = "fake-hybrid"

        def __init__(self, **_kwargs: Any) -> None:
            self._det = DeterministicOdiEngine()
            self._prop: Any = None

        def convert(self, m: MappingIR, prop: Any, cfg: ProjectConfig) -> ConversionResult:
            self._prop = prop
            res = self._det.convert(m, prop, cfg)
            for gf in res.files:
                if Path(gf.relative_path).parts[:2] == ("models", "marts"):
                    gf.content += "\n-- TODO(odi2dbt): fix on attempt 2\n"
            res.status = "PARTIAL"
            return res

        def fix(
            self,
            m: MappingIR,
            _prev: ConversionResult,
            _errors: list[ConversionDiagnostic],
            cfg: ProjectConfig,
        ) -> ConversionResult:
            return self._det.convert(m, self._prop, cfg)

    seen_only_files: list[set[Path]] = []
    seen_explain_totals: list[int] = []
    seen_compile_selects: list[tuple[str, list[str] | None]] = []

    real_static = odi_cli.validate_dbt_project_static
    real_explain = static_val.run_offline_explain

    def _spy_static(dbt_dir: Path, **kwargs: Any) -> Any:
        of = kwargs.get("only_files")
        if of is not None:
            seen_only_files.append({Path(p) for p in of})
        return real_static(dbt_dir, **kwargs)

    def _spy_explain(dbt_dir: Path, **kwargs: Any) -> Any:
        rep = real_explain(dbt_dir, **kwargs)
        seen_explain_totals.append(rep.models_total)
        return rep

    def _fake_compile(
        _dbt_dir: Path, *, command: str = "parse", select: list[str] | None = None, **_kw: Any
    ) -> DbtValidationReport:
        seen_compile_selects.append((command, list(select) if select is not None else None))
        return DbtValidationReport(status="PASS")

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _OneShotFixEngine)
    monkeypatch.setattr(odi_cli, "validate_dbt_project_static", _spy_static)
    monkeypatch.setattr(static_val, "run_offline_explain", _spy_explain)
    monkeypatch.setattr(odi_cli, "find_dbt_executable", lambda _e=None: "/fake/dbt")
    monkeypatch.setattr(odi_cli, "validate_dbt_compile", _fake_compile)

    rc, payload = _run_convert(
        ws["prop_paths"]["MAP_HYB"],
        ws["ir"],
        ws["dbt"],
        ws["state"],
        capsys,
        "--mode",
        "hybrid",
        "--max-fix-attempts",
        "2",
    )
    assert rc == 0, payload
    assert payload["conversions"][0]["status"] == "CONVERTED"

    assert len(seen_only_files) == 2
    for file_set in seen_only_files:
        assert file_set == {
            Path("models/staging/raw/stg_raw__src_map_hyb.sql"),
            Path("models/marts/dw/dim_map_hyb.sql"),
        }
    assert seen_explain_totals == [2, 2]

    assert seen_compile_selects == [("compile", ["+dim_map_hyb", "+stg_raw__src_map_hyb"])]


def test_offline_explain_and_dbt_compile_select_scope_to_single_mapping(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mappings = [_make_mapping("MAP_ALPHA"), _make_mapping("MAP_BETA")]
    ws = _setup_workspace(tmp_path, mappings)
    rc, _ = _run_convert(ws["prop"], ws["ir"], ws["dbt"], ws["state"], capsys)
    assert rc == 0

    ex = run_offline_explain(
        ws["dbt"],
        target_dialect="duckdb",
        target_rel_paths=[Path("models/marts/dw/dim_map_alpha.sql")],
    )
    assert not ex.diagnostics
    assert ex.models_total == 2
    assert set(ex.projections) == {"dim_map_alpha", "stg_raw__src_map_alpha"}
    assert ex.stub_tables_created == 1

    rep = validate_dbt_compile(
        ws["dbt"],
        offline_stubs=True,
        command="compile",
        select=["+dim_map_alpha"],
        timeout_s=300,
    )
    assert rep.passed, [d.message for d in rep.diagnostics]
    assert "--select +dim_map_alpha" in (rep.command or "")


def test_odi_merged_yaml_is_byte_identical_regardless_of_run_order(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mappings = [
        _make_mapping("MAP_Z", resolved_vars={"#PRJ.Z_VAR": "z"}),
        _make_mapping("MAP_A", resolved_vars={"#PRJ.A_VAR": "a"}),
        _make_mapping("MAP_M", resolved_vars={"#PRJ.M_VAR": "m"}),
    ]
    ws = _setup_workspace(tmp_path, mappings)

    dbt_zam = tmp_path / "dbt_zam"
    for name in ("MAP_Z", "MAP_A", "MAP_M"):
        rc, _ = _run_convert(ws["prop_paths"][name], ws["ir"], dbt_zam, tmp_path / "s1.db", capsys)
        assert rc == 0

    dbt_mza = tmp_path / "dbt_mza"
    for name in ("MAP_M", "MAP_Z", "MAP_A"):
        rc, _ = _run_convert(ws["prop_paths"][name], ws["ir"], dbt_mza, tmp_path / "s2.db", capsys)
        assert rc == 0

    dbt_all = tmp_path / "dbt_all"
    rc_all, _ = _run_convert(ws["prop"], ws["ir"], dbt_all, tmp_path / "s3.db", capsys)
    assert rc_all == 0

    shared_rel_paths = (
        Path("dbt_project.yml"),
        Path("selectors.yml"),
        Path("models/staging/raw/_raw__sources.yml"),
        Path("models/marts/dw/_dw__models.yml"),
    )
    for rel in shared_rel_paths:
        bytes_zam = (dbt_zam / rel).read_bytes()
        bytes_mza = (dbt_mza / rel).read_bytes()
        bytes_all = (dbt_all / rel).read_bytes()
        assert bytes_zam == bytes_mza, f"{rel} differs between Z->A->M and M->Z->A"
        assert bytes_zam == bytes_all, f"{rel} differs between incremental and batch"

    eng = DeterministicOdiEngine()
    cfg = ProjectConfig(target_dialect="duckdb")
    m_z = _make_mapping("MAP_Z", source_model="RAW")
    m_a = _make_mapping("MAP_A", source_model="raw")
    p_z = build_hierarchy_proposal(m_z, target_dialect="duckdb")
    p_a = build_hierarchy_proposal(m_a, target_dialect="duckdb")
    r_z = eng.convert(m_z, p_z, cfg)
    r_a = eng.convert(m_a, p_a, cfg)

    files_za, diags_za, _ = _merge_shared_yaml([(p_z, m_z, r_z), (p_a, m_a, r_a)])
    files_az, diags_az, _ = _merge_shared_yaml([(p_a, m_a, r_a), (p_z, m_z, r_z)])
    assert diags_za == [] and diags_az == []
    assert [(f.relative_path, f.content) for f in files_za] == [
        (f.relative_path, f.content) for f in files_az
    ]

    scaff_za = build_dbt_project_scaffold_files([p_z, p_a], vars_dict={"z_var": "z", "a_var": "a"})
    scaff_az = build_dbt_project_scaffold_files([p_a, p_z], vars_dict={"a_var": "a", "z_var": "z"})
    assert [(f.relative_path, f.content) for f in scaff_za] == [
        (f.relative_path, f.content) for f in scaff_az
    ]


def test_odi_incremental_merge_preserves_human_edited_shared_yaml(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_workspace(tmp_path, [_make_mapping("MAP_A"), _make_mapping("MAP_B")])
    rc1, _ = _run_convert(ws["prop_paths"]["MAP_A"], ws["ir"], ws["dbt"], ws["state"], capsys)
    assert rc1 == 0

    sel_path = ws["dbt"] / "selectors.yml"
    custom = "# hand-edited selectors.yml\nselectors:\n  - name: custom\n"
    sel_path.write_text(custom, encoding="utf-8")

    rc2, payload2 = _run_convert(
        ws["prop_paths"]["MAP_B"], ws["ir"], ws["dbt"], ws["state"], capsys
    )
    assert rc2 == 1
    assert payload2["files_skipped_human_edit"] == 1
    assert sel_path.read_text(encoding="utf-8") == custom

