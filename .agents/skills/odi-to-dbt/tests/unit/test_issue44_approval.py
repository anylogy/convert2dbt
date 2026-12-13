from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from signing_helpers import cli_approve

from odi2dbt.cli import main
from odi2dbt.core.approval import (
    ApprovalSeal,
    compute_overrides_sha256,
    compute_plan_sha256,
    mark_proposal_modified,
    reset_proposal_approval,
    seal_proposal,
    verify_approval,
    write_proposal_guarded,
)
from odi2dbt.core.naming import NameCollisionError, NameRegistry, stable_stem
from odi2dbt.models.config import OverridesConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal, proposal_filename
from odi2dbt.state.ledger import StateLedger

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_IKM_MERGE = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Incremental Update",
    options={"FLOW_CONTROL": "false"},
)


def _attr(
    name: str,
    datatype: str = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"a_{name}", name=name, datatype=datatype, length=length, **kw)


def _make_mapping(
    name: str = "MAP_ORDERS",
    *,
    folder: str = "SALES",
    source_sha256: str = "a" * 64,
    target_table: str = "TGT_ORDERS",
    extra_components: list[ComponentIR] | None = None,
    extra_connections: list[ConnectionIR] | None = None,
    variables: list[dict[str, str]] | None = None,
    resolved_vars: dict[str, str] | None = None,
    ikm: KnowledgeModuleIR = _IKM_TRUNC,
    source_kms: list[KnowledgeModuleIR] | None = None,
    target_extra_attrs: list[AttributeIR] | None = None,
) -> MappingIR:
    src_attrs = [
        _attr("ORDER_ID", "NUMBER", 10, is_pk=True),
        _attr("AMOUNT", "NUMBER", 12, scale=2),
        _attr("JRN_DATE", "DATE", None),
    ]
    tgt_attrs = [
        _attr("ORDER_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORDER_ID"),
        _attr("AMOUNT", "NUMBER", 12, scale=2, expression="SRC_ORDERS.AMOUNT"),
        _attr("JRN_DATE", "DATE", None, expression="SRC_ORDERS.JRN_DATE"),
        *(target_extra_attrs or []),
    ]
    comps = [
        ComponentIR(
            comp_id="S1",
            name="SRC_ORDERS",
            comp_type="DATASTORE",
            role="SOURCE",
            model_name="RAW_SRC",
            table_name="ORDERS",
            attributes=src_attrs,
            knowledge_modules=list(source_kms or []),
        ),
        *(extra_components or []),
        ComponentIR(
            comp_id="T1",
            name=target_table,
            comp_type="DATASTORE",
            role="TARGET",
            model_name="DW_TGT",
            table_name=target_table,
            attributes=tgt_attrs,
            knowledge_modules=[ikm],
        ),
    ]
    conns = [
        ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUT", to_comp=target_table, to_cp="IN"),
        *(extra_connections or []),
    ]
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256=source_sha256,
        project_name="PRJ",
        folder_name=folder,
        mapping_name=name,
        source_technologies=["oracle"],
        variables=list(variables or []),
        resolved_vars=dict(resolved_vars or {}),
        components=comps,
        connections=conns,
    )


def _write_ir_corpus(tmp_path: Path, mappings: list[MappingIR]) -> Path:
    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True, exist_ok=True)
    (ir_dir / "packages").mkdir(parents=True, exist_ok=True)
    files: list[str] = []
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}.json"
        (ir_dir / "mappings" / fname).write_text(m.model_dump_json(indent=2), encoding="utf-8")
        files.append(fname)
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r_test", files_parsed=len(mappings), mappings=files).model_dump_json(
            indent=2
        ),
        encoding="utf-8",
    )
    return ir_dir


def test_stable_stem_is_deterministic_ascii_and_collision_resistant() -> None:
    s1 = stable_stem("SALES", "MAP_ORDERS")
    assert s1 == stable_stem("SALES", "MAP_ORDERS")
    assert s1.startswith("sales__map_orders__")
    assert len(s1.split("__")[-1]) == 8

    assert stable_stem("SALES", "Load-1") != stable_stem("SALES", "Load 1")
    assert stable_stem("A_B", "C") != stable_stem("A", "B_C")
    assert stable_stem("SALES", "MAP_A") != stable_stem("FINANCE", "MAP_A")
    assert stable_stem("SALES", "MAP_A") != stable_stem("sales", "MAP_A")

    tr = stable_stem("İŞ", "ÇALIŞAN")
    assert tr.startswith("is__calisan__")
    assert tr.isascii()
    assert stable_stem("!!!", "???").startswith("unnamed__")

    assert stable_stem("SALES", "MAP_A", hash_len=0) == "sales__map_a"
    assert len(stable_stem("SALES", "MAP_A", hash_len=12).split("__")[-1]) == 12
    with pytest.raises(ValueError, match="at least one part"):
        stable_stem()
    with pytest.raises(ValueError, match="hash_len"):
        stable_stem("SALES", hash_len=-1)
    with pytest.raises(ValueError, match="hash_len"):
        stable_stem("SALES", hash_len=65)


def test_name_registry_detects_collisions_and_is_idempotent_for_same_owner() -> None:
    reg = NameRegistry()
    assert reg.register("sales__map_a.yml", "SALES/MAP_A") == "sales__map_a.yml"
    assert "sales__map_a.yml" in reg
    assert "SALES__MAP_A.YML" in reg
    assert reg.owner_of("sales__map_a.yml") == "SALES/MAP_A"
    assert len(reg) == 1

    assert reg.register("SALES__MAP_A.YML", "SALES/MAP_A") == "sales__map_a.yml"

    with pytest.raises(NameCollisionError, match="SALES/MAP_A") as exc_info:
        reg.register("sales__map_a.yml", "SALES/MAP-A")
    assert isinstance(exc_info.value, ValueError)

    cs = NameRegistry(case_insensitive=False)
    cs.register("MapA", "F/MapA")
    cs.register("mapa", "F/mapa")
    assert cs.items() == {"MapA": "F/MapA", "mapa": "F/mapa"}
    with pytest.raises(NameCollisionError):
        cs.register("MapA", "F/Other")

    with pytest.raises(ValueError, match="non-empty"):
        reg.register("  ", "SALES/M")
    with pytest.raises(ValueError, match="non-empty"):
        reg.register("ok.yml", " ")


def test_propose_keeps_distinct_folders_separate_and_rejects_filename_collisions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m_sales = _make_mapping("MAP_LOAD", folder="SALES", target_table="TGT_SALES")
    m_fin = _make_mapping("MAP_LOAD", folder="FINANCE", target_table="TGT_FIN")
    ir_dir = _write_ir_corpus(tmp_path / "diff_folders", [m_sales, m_fin])
    prop_dir = tmp_path / "diff_folders" / "proposals"
    state_db = tmp_path / "diff_folders" / "state.db"

    rc = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["proposals_count"] == 2
    sales_yml = prop_dir / proposal_filename("SALES", "MAP_LOAD")
    fin_yml = prop_dir / proposal_filename("FINANCE", "MAP_LOAD")
    assert sales_yml.is_file()
    assert fin_yml.is_file()
    p_sales = HierarchyProposal.from_yaml(sales_yml)
    p_fin = HierarchyProposal.from_yaml(fin_yml)
    assert p_sales.proposal_id != p_fin.proposal_id
    with StateLedger(state_db) as ledger:
        assert len(ledger.latest_proposals()) == 2

    m_dash = _make_mapping("Load-1", folder="SALES", target_table="TGT_1")
    m_space = _make_mapping("Load 1", folder="SALES", target_table="TGT_2")
    ir_disambig = _write_ir_corpus(tmp_path / "disambig", [m_dash, m_space])
    prop_disambig = tmp_path / "disambig" / "proposals"
    db_disambig = tmp_path / "disambig" / "state.db"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_disambig),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_disambig),
                "--state-db",
                str(db_disambig),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (prop_disambig / proposal_filename("SALES", "Load-1")).is_file()
    assert (prop_disambig / proposal_filename("SALES", "Load 1")).is_file()

    m_standalone = _make_mapping("PKG_DUP", folder="SALES", target_table="TGT_1")
    m_packaged = _make_mapping("MAP_INNER", folder="SALES", target_table="TGT_2").model_copy(
        update={"package_name": "PKG_DUP"}
    )
    ir_col = _write_ir_corpus(tmp_path / "collision", [m_standalone, m_packaged])
    prop_col = tmp_path / "collision" / "proposals"
    db_col = tmp_path / "collision" / "state.db"
    expected_col_name = proposal_filename("SALES", "PKG_DUP")
    with pytest.raises(NameCollisionError, match=expected_col_name):
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_col),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_col),
                "--state-db",
                str(db_col),
            ]
        )
    assert list(prop_col.glob("*.yml")) == []

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_col),
                "--mapping",
                "PKG_DUP",
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_col),
                "--state-db",
                str(db_col),
            ]
        )
        == 0
    )
    capsys.readouterr()
    with pytest.raises(NameCollisionError, match="SALES/PKG_DUP"):
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_col),
                "--mapping",
                "MAP_INNER",
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_col),
                "--state-db",
                str(db_col),
            ]
        )


def test_compute_plan_and_overrides_sha256_canonical_semantics(tmp_path: Path) -> None:
    m = _make_mapping()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")

    h_base = compute_plan_sha256(prop)
    assert len(h_base) == 64

    annotated = prop.model_copy(
        update={
            "status": "APPROVED",
            "plan_sha256": "f" * 64,
            "overrides_sha256": "e" * 64,
            "approved_by": "alice",
            "approved_at": "2026-01-01T00:00:00+00:00",
            "approval_note": "LGTM",
        }
    )
    assert compute_plan_sha256(annotated) == h_base

    dumped = prop.model_dump(mode="json")
    reversed_dict = dict(reversed(list(dumped.items())))
    assert compute_plan_sha256(reversed_dict) == h_base

    assert compute_plan_sha256(prop.model_copy(update={"skip": True})) != h_base
    assert compute_plan_sha256(prop.model_copy(update={"target_dialect": "oracle"})) != h_base
    assert compute_plan_sha256(prop.model_copy(update={"source_sha256": "b" * 64})) != h_base
    edited_models = [
        pm.model_copy(update={"materialization": "view"}) if pm.layer == "marts" else pm
        for pm in prop.models
    ]
    assert compute_plan_sha256(prop.model_copy(update={"models": edited_models})) != h_base

    empty_file = tmp_path / "empty_ov.yml"
    empty_file.write_text("{}\n", encoding="utf-8")
    h_empty = compute_overrides_sha256(None)
    assert h_empty == compute_overrides_sha256({})
    assert h_empty == compute_overrides_sha256(OverridesConfig())
    assert h_empty == compute_overrides_sha256(empty_file)

    ov1 = {"var_defaults": {"PRJ.D": "2026-01-01"}, "lookup_tiebreakers": {"LKP_A": "ID DESC"}}
    ov2 = {"lookup_tiebreakers": {"LKP_A": "ID DESC"}, "var_defaults": {"PRJ.D": "2026-01-01"}}
    ov3 = {"lookup_tiebreakers": {"LKP_A": "ID ASC"}, "var_defaults": {"PRJ.D": "2026-01-01"}}
    assert compute_overrides_sha256(ov1) == compute_overrides_sha256(ov2)
    assert compute_overrides_sha256(ov1) != compute_overrides_sha256(ov3)
    assert compute_overrides_sha256(ov1) != h_empty


def test_verify_approval_enforces_status_and_all_three_seal_hashes() -> None:
    m = _make_mapping(source_sha256="1" * 64)
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    ov = OverridesConfig(var_defaults={"PRJ.X": "42"})

    err = verify_approval(prop, expected_source_sha256=m.source_sha256, overrides=ov)
    assert err is not None and "PROPOSED" in err

    sealed = seal_proposal(prop, overrides=ov, approved_by="alice", approved_at="2026-01-01T00:00:00+00:00")
    seal = ApprovalSeal.compute(prop, ov)
    assert seal.is_complete()
    assert (sealed.source_sha256, sealed.plan_sha256, sealed.overrides_sha256) == (
        seal.source_sha256,
        seal.plan_sha256,
        seal.overrides_sha256,
    )
    assert verify_approval(sealed, expected_source_sha256=m.source_sha256, overrides=ov) is None

    mod_with_hashes = sealed.model_copy(update={"status": "MODIFIED"})
    err_mod = verify_approval(mod_with_hashes, expected_source_sha256=m.source_sha256, overrides=ov)
    assert err_mod is not None and "MODIFIED" in err_mod

    marked = mark_proposal_modified(sealed, note="edited target")
    assert marked.status == "MODIFIED"
    assert marked.plan_sha256 == ""
    assert marked.overrides_sha256 == ""
    assert marked.approved_by is None
    assert marked.approved_at is None
    assert verify_approval(marked, expected_source_sha256=m.source_sha256, overrides=ov) is not None

    no_plan = sealed.model_copy(update={"plan_sha256": ""})
    assert "plan_sha256" in (
        verify_approval(no_plan, expected_source_sha256=m.source_sha256, overrides=ov) or ""
    )
    no_ov = sealed.model_copy(update={"overrides_sha256": ""})
    assert "overrides_sha256" in (
        verify_approval(no_ov, expected_source_sha256=m.source_sha256, overrides=ov) or ""
    )

    assert "source_sha256" in (
        verify_approval(sealed, expected_source_sha256="2" * 64, overrides=ov) or ""
    )

    tampered_src = sealed.model_copy(update={"source_sha256": "2" * 64})
    assert "plan_sha256" in (
        verify_approval(tampered_src, expected_source_sha256="2" * 64, overrides=ov) or ""
    )

    tampered_plan = sealed.model_copy(update={"skip": True})
    assert "plan_sha256" in (
        verify_approval(tampered_plan, expected_source_sha256=m.source_sha256, overrides=ov) or ""
    )

    changed_ov = OverridesConfig(var_defaults={"PRJ.X": "99"})
    assert "overrides_sha256" in (
        verify_approval(sealed, expected_source_sha256=m.source_sha256, overrides=changed_ov) or ""
    )

    reset = reset_proposal_approval(sealed)
    assert reset.status == "PROPOSED"
    assert reset.plan_sha256 == ""
    assert reset.overrides_sha256 == ""
    assert reset.approved_by is None
    assert reset.approved_at is None
    assert reset.approval_note is None


def test_write_proposal_guarded_preserves_reviewed_and_resets_on_force(tmp_path: Path) -> None:
    m = _make_mapping()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    path = tmp_path / "sales__map_orders.yml"

    assert write_proposal_guarded(prop, path, force=False) == "WRITTEN"
    assert HierarchyProposal.from_yaml(path).status == "PROPOSED"

    prop_v2 = prop.model_copy(update={"skip": True})
    assert write_proposal_guarded(prop_v2, path, force=False) == "WRITTEN"
    assert HierarchyProposal.from_yaml(path).skip is True

    approved = seal_proposal(
        prop, approved_by="alice", approved_at="2026-01-01T00:00:00+00:00", approval_note="ok"
    )
    path.write_text(approved.to_yaml(), encoding="utf-8")
    before_bytes = path.read_bytes()
    assert write_proposal_guarded(prop_v2, path, force=False) == "PRESERVED_REVIEWED"
    assert path.read_bytes() == before_bytes

    modified = mark_proposal_modified(approved, note="reviewer edits")
    path.write_text(modified.to_yaml(), encoding="utf-8")
    before_mod = path.read_bytes()
    assert write_proposal_guarded(prop_v2, path, force=False) == "PRESERVED_REVIEWED"
    assert path.read_bytes() == before_mod

    assert write_proposal_guarded(approved, path, force=True) == "WRITTEN"
    reloaded = HierarchyProposal.from_yaml(path)
    assert reloaded.status == "PROPOSED"
    assert reloaded.plan_sha256 == ""
    assert reloaded.overrides_sha256 == ""
    assert reloaded.approved_by is None
    assert reloaded.approved_at is None
    assert reloaded.approval_note is None

    other = build_hierarchy_proposal(_make_mapping("MAP_OTHER"), target_dialect="duckdb")
    with pytest.raises(NameCollisionError, match="SALES/MAP_ORDERS"):
        write_proposal_guarded(other, path, force=False)


def test_cli_propose_protects_approved_and_modified_unless_force(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _make_mapping(source_sha256="a" * 64)
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    prop_file = prop_dir / proposal_filename("SALES", "MAP_ORDERS")

    rc_app = cli_approve(main,
        [
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_file),
            "--note",
            "reviewed",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="alice")
    app_out = json.loads(capsys.readouterr().out)
    assert rc_app == 0
    assert app_out["approved"] is True
    approved_prop = HierarchyProposal.from_yaml(prop_file)
    assert approved_prop.status == "APPROVED"
    assert approved_prop.source_sha256 == "a" * 64
    assert len(approved_prop.plan_sha256) == 64
    assert len(approved_prop.overrides_sha256) == 64
    assert approved_prop.approved_by == "alice"
    approved_bytes = prop_file.read_bytes()

    rc_diff = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc_diff == 1
    assert "kept reviewed proposal" in captured.err
    assert prop_file.read_bytes() == approved_bytes

    rc_force_same = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--out-proposal",
            str(prop_dir),
            "--force",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    capsys.readouterr()
    assert rc_force_same == 0
    same_reset = HierarchyProposal.from_yaml(prop_file)
    assert same_reset.status == "PROPOSED"
    assert same_reset.plan_sha256 == ""
    assert same_reset.overrides_sha256 == ""
    assert same_reset.approved_by is None
    assert same_reset.approved_at is None
    assert same_reset.approval_note is None

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_file),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice")
        == 0
    )
    capsys.readouterr()
    rc_mod = main(
        [
            "approve",
            "--proposal",
            str(prop_file),
            "--status",
            "MODIFIED",
            "--note",
            "editing plan",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    mod_out = json.loads(capsys.readouterr().out)
    assert rc_mod == 0
    assert mod_out["approved"] is False
    assert mod_out["status"] == "MODIFIED"
    mod_prop = HierarchyProposal.from_yaml(prop_file)
    assert mod_prop.status == "MODIFIED"
    assert mod_prop.plan_sha256 == ""
    assert mod_prop.overrides_sha256 == ""
    assert mod_prop.approved_by is None
    assert mod_prop.approved_at is None
    mod_bytes = prop_file.read_bytes()

    rc_diff_mod = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_diff_mod == 1
    capsys.readouterr()
    assert prop_file.read_bytes() == mod_bytes

    rc_force = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--out-proposal",
            str(prop_dir),
            "--force",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    capsys.readouterr()
    assert rc_force == 0
    reset_prop = HierarchyProposal.from_yaml(prop_file)
    assert reset_prop.status == "PROPOSED"
    assert reset_prop.target_dialect == "postgres"
    assert reset_prop.plan_sha256 == ""
    assert reset_prop.overrides_sha256 == ""
    assert reset_prop.approved_by is None
    assert reset_prop.approved_at is None
    assert reset_prop.approval_note is None
    with StateLedger(state_db) as ledger:
        latest = ledger.latest_proposals()
        assert latest[0]["status"] == "PROPOSED"
        assert latest[0]["approved_by"] is None


def test_cli_approve_refuses_missing_source_sha256_and_missing_overrides(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _make_mapping(source_sha256="")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    prop_file = tmp_path / "no_sha.yml"
    prop_file.write_text(prop.to_yaml(), encoding="utf-8")
    before = prop_file.read_bytes()

    rc = cli_approve(
        main,
        [
            "approve",
            "--proposal",
            str(prop_file),
            "--state-db",
            str(tmp_path / "s.db"),
            "--format",
            "json",
        ],
        principal="alice",
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert out["approved"] is False
    assert out["status"] == "REFUSED"
    assert "source_sha256" in out["proposals"][0]["reason"]
    assert prop_file.read_bytes() == before
    assert not (tmp_path / "no_sha.approval.json").exists()

    with pytest.raises(FileNotFoundError, match="overrides file not found"):
        cli_approve(main,
            [
                "approve",
                "--proposal",
                str(prop_file),
                "--overrides",
                str(tmp_path / "missing_overrides.yml"),
                "--state-db",
                str(tmp_path / "s.db"),
            ], principal="alice")


def test_cli_convert_refuses_unsealed_modified_tampered_plan_and_changed_export(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _make_mapping(source_sha256="a" * 64)
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()
    prop_file = prop_dir / proposal_filename("SALES", "MAP_ORDERS")

    def _run_convert(dbt_sub: str) -> tuple[int, dict[str, Any], Path]:
        dbt_dir = tmp_path / dbt_sub
        rc = main(
            [
                "convert",
                "--proposal",
                str(prop_file),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(dbt_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        return rc, json.loads(capsys.readouterr().out), dbt_dir

    raw = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
    raw["status"] = "APPROVED"
    prop_file.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    rc1, out1, dbt1 = _run_convert("dbt_unsealed")
    assert rc1 == 1
    assert out1["files_written"] == 0
    assert any(d["code"] == "ODI-GEN-010" and "plan_sha256" in d["message"] for d in out1["diagnostics"])
    assert not dbt1.exists()

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_file),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice")
        == 0
    )
    capsys.readouterr()
    rc_ok, out_ok, dbt_ok = _run_convert("dbt_ok")
    assert rc_ok == 0, out_ok
    assert out_ok["result"] == "OK"
    assert list((dbt_ok / "models" / "marts").rglob("*.sql"))

    sealed_yaml = prop_file.read_text(encoding="utf-8")

    mod_data = yaml.safe_load(sealed_yaml)
    mod_data["status"] = "MODIFIED"
    prop_file.write_text(yaml.safe_dump(mod_data, sort_keys=False), encoding="utf-8")
    rc_mod, out_mod, dbt_mod = _run_convert("dbt_mod")
    assert rc_mod == 1
    assert out_mod["files_written"] == 0
    assert any(d["code"] == "ODI-GEN-010" and "MODIFIED" in d["message"] for d in out_mod["diagnostics"])
    assert not dbt_mod.exists()

    tampered_data = yaml.safe_load(sealed_yaml)
    for pm in tampered_data["models"]:
        if pm["layer"] == "marts":
            pm["materialization"] = "view"
    prop_file.write_text(yaml.safe_dump(tampered_data, sort_keys=False), encoding="utf-8")
    rc_plan, out_plan, dbt_plan = _run_convert("dbt_tampered_plan")
    assert rc_plan == 1
    assert out_plan["files_written"] == 0
    assert any(d["code"] == "ODI-GEN-010" and "plan_sha256" in d["message"] for d in out_plan["diagnostics"])
    assert not dbt_plan.exists()

    prop_file.write_text(sealed_yaml, encoding="utf-8")
    extra_ov = tmp_path / "extra_ov.yml"
    extra_ov.write_text(yaml.safe_dump({"run_id_var": "odi_sess_no"}), encoding="utf-8")
    dbt_extra_ov = tmp_path / "dbt_extra_ov"
    rc_extra_ov = main(
        [
            "convert",
            "--proposal",
            str(prop_file),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(extra_ov),
            "--dbt-dir",
            str(dbt_extra_ov),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_extra_ov = json.loads(capsys.readouterr().out)
    assert rc_extra_ov == 1
    assert out_extra_ov["files_written"] == 0
    assert any(
        d["code"] == "ODI-GEN-010" and "overrides_sha256" in d["message"]
        for d in out_extra_ov["diagnostics"]
    )
    assert not dbt_extra_ov.exists()

    prop_file.write_text(sealed_yaml, encoding="utf-8")
    ir_file = ir_dir / "mappings" / "m_0.json"
    ir_data = json.loads(ir_file.read_text(encoding="utf-8"))
    ir_data["source_sha256"] = "b" * 64
    ir_file.write_text(json.dumps(ir_data), encoding="utf-8")
    rc_src, out_src, dbt_src = _run_convert("dbt_changed_src")
    assert rc_src == 1
    assert out_src["files_written"] == 0
    assert any(d["code"] == "ODI-GEN-010" and "source_sha256" in d["message"] for d in out_src["diagnostics"])
    assert not dbt_src.exists()


@pytest.mark.parametrize(
    ("section", "initial_ov", "mutated_ov"),
    [
        (
            "lookup_tiebreakers",
            {"lookup_tiebreakers": {"LKP_CUST": "SRC_ORDERS.ORDER_ID DESC"}},
            {"lookup_tiebreakers": {"LKP_CUST": "SRC_ORDERS.ORDER_ID ASC"}},
        ),
        (
            "aggregate_overrides",
            {"aggregate_overrides": {"AGG_ORD": {"AMOUNT": "MAX(SRC_ORDERS.AMOUNT)"}}},
            {"aggregate_overrides": {"AGG_ORD": {"AMOUNT": "MIN(SRC_ORDERS.AMOUNT)"}}},
        ),
        (
            "var_defaults",
            {"var_defaults": {"PRJ.LOAD_DATE": "2026-01-01"}},
            {"var_defaults": {"PRJ.LOAD_DATE": "2026-02-01"}},
        ),
        (
            "refreshed_var_overrides",
            {"refreshed_var_overrides": {"PRJ.REF_DT": "rt_dt_v1"}},
            {"refreshed_var_overrides": {"PRJ.REF_DT": "rt_dt_v2"}},
        ),
        (
            "cdc_watermark_overrides",
            {"cdc_watermark_overrides": {"SRC_ORDERS": "JRN_DATE"}},
            {"cdc_watermark_overrides": {"SRC_ORDERS": {"source_column": "JRN_DATE", "target_column": "JRN_DATE"}}},
        ),
        (
            "unmapped_column_overrides",
            {"unmapped_column_overrides": {"TGT_ORDERS": {"NOTE": "'A'"}}},
            {"unmapped_column_overrides": {"TGT_ORDERS": {"NOTE": "'B'"}}},
        ),
        (
            "type_overrides",
            {"type_overrides": {"TGT_ORDERS": {"AMOUNT": "DECIMAL(18, 2)"}}},
            {"type_overrides": {"TGT_ORDERS": {"AMOUNT": "DECIMAL(20, 4)"}}},
        ),
        (
            "run_id_var",
            {"run_id_var": "odi_sess_no"},
            {"run_id_var": "airflow_run_id"},
        ),
    ],
    ids=[
        "lookup_tiebreakers",
        "aggregate_overrides",
        "var_defaults",
        "refreshed_var_overrides",
        "cdc_watermark_overrides",
        "unmapped_column_overrides",
        "type_overrides",
        "run_id_var",
    ],
)
def test_cli_convert_refuses_post_approval_override_edits_across_all_convert_time_sections(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    section: str,
    initial_ov: dict[str, Any],
    mutated_ov: dict[str, Any],
) -> None:
    extra_comps = [
        ComponentIR(
            comp_id="L1",
            name="LKP_CUST",
            comp_type="LOOKUP",
            role="TRANSFORM",
            attributes=[_attr("ORDER_ID")],
        ),
        ComponentIR(
            comp_id="A1",
            name="AGG_ORD",
            comp_type="AGGREGATE",
            role="TRANSFORM",
            attributes=[_attr("AMOUNT")],
        ),
    ]
    m = _make_mapping(
        extra_components=extra_comps,
        variables=[
            {"name": "PRJ.LOAD_DATE", "scope": "PRJ"},
            {"name": "PRJ.REF_DT", "scope": "PRJ"},
        ],
        target_extra_attrs=[
            AttributeIR(attr_id="a_NOTE", name="NOTE", datatype="VARCHAR2", length=20, nullable=True),
        ],
    )
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"
    ov_file = tmp_path / "overrides.yml"
    ov_file.write_text(yaml.safe_dump(initial_ov, sort_keys=False), encoding="utf-8")

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(ov_file),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--overrides",
                str(ov_file),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice")
        == 0
    )
    capsys.readouterr()

    ov_file.write_text(yaml.safe_dump(mutated_ov, sort_keys=False), encoding="utf-8")
    dbt_refused = tmp_path / f"dbt_refused_{section}"
    rc_bad = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(ov_file),
            "--dbt-dir",
            str(dbt_refused),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_bad = json.loads(capsys.readouterr().out)
    assert rc_bad == 1
    assert out_bad["files_written"] == 0
    assert any(
        d["code"] == "ODI-GEN-010" and "overrides_sha256" in d["message"]
        for d in out_bad["diagnostics"]
    )
    assert not dbt_refused.exists()

    dbt_omitted = tmp_path / f"dbt_omitted_{section}"
    rc_omit = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_omitted),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_omit = json.loads(capsys.readouterr().out)
    assert rc_omit == 1
    assert out_omit["files_written"] == 0
    assert any(
        d["code"] == "ODI-GEN-010" and "overrides_sha256" in d["message"]
        for d in out_omit["diagnostics"]
    )
    assert not dbt_omitted.exists()

    prop_file = next(prop_dir.glob("*.yml"))
    sealed_before = prop_file.read_bytes()
    rc_reprop = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(ov_file),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    capsys.readouterr()
    assert rc_reprop == 1
    assert prop_file.read_bytes() == sealed_before

    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--overrides",
                str(ov_file),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice")
        == 0
    )
    capsys.readouterr()
    dbt_reapp = tmp_path / f"dbt_reapp_{section}"
    main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(ov_file),
            "--dbt-dir",
            str(dbt_reapp),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_reapp = json.loads(capsys.readouterr().out)
    assert not any(d["code"] == "ODI-GEN-010" for d in out_reapp["diagnostics"])


def test_docs_document_unified_modified_and_approval_seal_contract() -> None:
    skill_root = Path(__file__).resolve().parents[2]
    skill_md = (skill_root / "SKILL.md").read_text(encoding="utf-8")
    overrides_md = (skill_root / "references" / "overrides.md").read_text(encoding="utf-8")

    for doc in (skill_md, overrides_md):
        assert "PROPOSED" in doc
        assert "MODIFIED" in doc
        assert "APPROVED" in doc
        assert "source_sha256" in doc
        assert "plan_sha256" in doc
        assert "overrides_sha256" in doc
        assert "odi2dbt approve" in doc
