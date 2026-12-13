from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml
from signing_helpers import cli_approve

from inf2dbt.cli import main
from inf2dbt.core.approval import (
    ApprovalSeal,
    compute_overrides_sha256,
    compute_plan_sha256,
    compute_source_sha256,
    seal_proposal,
    verify_approval,
    write_proposal_guarded,
)
from inf2dbt.core.naming import NameCollisionError, NameRegistry, stable_stem
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    MappletIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
)
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel, SelectorSpec
from inf2dbt.propose.hierarchy_planner import load_overrides, load_proposals
from inf2dbt.state.ledger import StateLedger

SKILL_ROOT = Path(__file__).resolve().parents[2]


def _make_mapping(
    *,
    folder: str,
    name: str,
    target_name: str,
    source_sha256: str,
    source_table: str = "SRC_ORDERS",
    reused_mapplets: list[str] | None = None,
) -> MappingIR:
    nodes = [
        NodeIR(
            instance_name=source_table,
            transformation_name=source_table,
            node_type="Source Definition",
            attributes={"database_type": "Oracle", "dbdname": f"{folder}_DB"},
            ports=[PortIR(name="ORDER_ID", datatype="integer", port_type="OUTPUT")],
        ),
        NodeIR(
            instance_name=f"SQ_{source_table}",
            transformation_name=f"SQ_{source_table}",
            node_type="Source Qualifier",
            associated_sources=[source_table],
            ports=[PortIR(name="ORDER_ID", datatype="integer", port_type="INPUT/OUTPUT")],
        ),
        NodeIR(
            instance_name=target_name,
            transformation_name=target_name,
            node_type="Target Definition",
            ports=[
                PortIR(
                    name="ORDER_ID",
                    datatype="integer",
                    port_type="INPUT",
                    key_type="PRIMARY KEY",
                )
            ],
        ),
    ]
    conns = [
        ConnectorIR(
            from_instance=source_table,
            from_field="ORDER_ID",
            to_instance=f"SQ_{source_table}",
            to_field="ORDER_ID",
        ),
        ConnectorIR(
            from_instance=f"SQ_{source_table}",
            from_field="ORDER_ID",
            to_instance=target_name,
            to_field="ORDER_ID",
        ),
    ]
    return MappingIR(
        source_file=f"{folder}_{name}.xml",
        source_sha256=source_sha256,
        folder_name=folder,
        mapping_name=name,
        nodes=nodes,
        connectors=conns,
        reused_mapplets=list(reused_mapplets or []),
    )


def _make_workflow(
    *,
    folder: str,
    workflow_name: str,
    mapping_name: str,
    source_sha256: str,
) -> WorkflowIR:
    sess = f"s_{mapping_name}"
    return WorkflowIR(
        source_file=f"{folder}_{workflow_name}.xml",
        source_sha256=source_sha256,
        folder_name=folder,
        workflow_name=workflow_name,
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name=sess,
                task_type="Session",
                mapping_name=mapping_name,
                session_name=sess,
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task=sess)],
    )


def _sample_proposal(
    *,
    folder_name: str = "HR",
    workflow_name: str = "wf_daily",
    source_sha256: str = "a" * 64,
) -> HierarchyProposal:
    return HierarchyProposal(
        proposal_id=f"prop_{stable_stem(folder_name, workflow_name)}",
        workflow_name=workflow_name,
        folder_name=folder_name,
        approval_status="PROPOSED",
        source_sha256=source_sha256,
        models=[
            ProposedModel(
                model_name="stg_hr__orders",
                layer="staging",
                relative_path=Path("models/staging/hr/stg_hr__orders.sql"),
                materialization="view",
                source_mapping="m_orders",
                upstream_refs=["source:hr.src_orders"],
            ),
            ProposedModel(
                model_name="dim_orders",
                layer="marts",
                relative_path=Path("models/marts/hr/dim_orders.sql"),
                materialization="table",
                source_mapping="m_orders",
                upstream_refs=["stg_hr__orders"],
                target_instance="DIM_ORDERS",
            ),
        ],
        cosmos_dag_path=Path("airflow/dags/dag_wf_daily.py"),
        selectors=[SelectorSpec(name="wf_daily", description="Orders workflow")],
    )


def test_stable_stem_is_deterministic_collision_safe_and_filesystem_safe() -> None:
    s1 = stable_stem("FolderA", "wf_daily")
    s2 = stable_stem("FolderB", "wf_daily")
    assert s1 == stable_stem("FolderA", "wf_daily")
    assert s1 != s2
    assert s1.startswith("foldera__wf_daily__")
    assert s2.startswith("folderb__wf_daily__")
    assert re.fullmatch(r"[a-z0-9_]+__[0-9a-f]{8}", s1)

    assert stable_stem("Folder-1", "wf_load") != stable_stem("Folder_1", "wf_load")
    assert stable_stem("A__B", "C") != stable_stem("A", "B__C")
    assert stable_stem("HR", "wf_load") != stable_stem("hr", "wf_load")

    unsafe = stable_stem("../etc/passwd", "a/b\\c")
    assert "/" not in unsafe and "\\" not in unsafe and ".." not in unsafe
    assert re.fullmatch(r"[a-z0-9_]+__[0-9a-f]{8}", unsafe)

    blank = stable_stem("", "---")
    assert blank.startswith("unnamed__")

    s12 = stable_stem("HR", "wf_daily", hash_len=12)
    assert re.fullmatch(r"hr__wf_daily__[0-9a-f]{12}", s12)
    long_stem = stable_stem("F" * 200, "W" * 200)
    assert len(long_stem) <= 130
    assert re.fullmatch(r"[a-z0-9_]+__[0-9a-f]{8}", long_stem)

    with pytest.raises(ValueError, match="at least one part"):
        stable_stem()
    with pytest.raises(ValueError, match="hash_len"):
        stable_stem("HR", "wf", hash_len=0)
    with pytest.raises(ValueError, match="hash_len"):
        stable_stem("HR", "wf", hash_len=65)


def test_name_registry_fails_closed_on_collision() -> None:
    assert issubclass(NameCollisionError, ValueError)

    reg = NameRegistry(namespace="proposal_file")
    assert reg.register("hr__wf_daily.yml", "HR/wf_daily") == "hr__wf_daily.yml"
    assert reg.claim("hr__wf_daily.yml", "HR/wf_daily") == "hr__wf_daily.yml"
    assert "hr__wf_daily.yml" in reg
    assert "HR__WF_DAILY.YML" in reg
    assert reg.owner_of("hr__wf_daily.yml") == "HR/wf_daily"
    assert len(reg) == 1

    with pytest.raises(NameCollisionError, match="proposal_file collision"):
        reg.register("HR__WF_DAILY.YML", "FIN/wf_daily")

    cs_reg = NameRegistry(namespace="model", case_sensitive=True)
    cs_reg.register("Foo", "owner_a")
    cs_reg.register("foo", "owner_b")
    assert len(cs_reg) == 2


def test_compute_plan_sha256_ignores_approval_meta_and_detects_plan_edits() -> None:
    prop = _sample_proposal()
    base_hash = compute_plan_sha256(prop)
    assert len(base_hash) == 64

    annotated = prop.model_copy(
        update={
            "approval_status": "APPROVED",
            "source_sha256": "b" * 64,
            "plan_sha256": base_hash,
            "overrides_sha256": "c" * 64,
            "approved_by": "alice",
            "approved_at": "2026-12-13T10:00:00+00:00",
            "approval_note": "Reviewed",
        }
    )
    assert compute_plan_sha256(annotated) == base_hash

    edited_mat = prop.model_copy(
        update={
            "models": [
                prop.models[0],
                prop.models[1].model_copy(update={"materialization": "incremental"}),
            ]
        }
    )
    assert compute_plan_sha256(edited_mat) != base_hash

    edited_dag = prop.model_copy(update={"cosmos_dag_path": Path("airflow/dags/dag_other.py")})
    assert compute_plan_sha256(edited_dag) != base_hash

    edited_offload = prop.model_copy(update={"offload_tasks": ["m_offload"]})
    assert compute_plan_sha256(edited_offload) != base_hash


def test_compute_overrides_sha256_canonical_empty_and_sensitive_to_all_fields() -> None:
    empty_none = compute_overrides_sha256(None)
    empty_obj = compute_overrides_sha256(OverridesConfig())
    empty_dict = compute_overrides_sha256({})
    assert empty_none == empty_obj == empty_dict
    assert len(empty_none) == 64

    ov_a = OverridesConfig(schema_mappings={"B": "b", "A": "a"}, run_id_var="wf_run_id")
    ov_b = OverridesConfig(schema_mappings={"A": "a", "B": "b"}, run_id_var="wf_run_id")
    assert compute_overrides_sha256(ov_a) == compute_overrides_sha256(ov_b)

    variants = [
        OverridesConfig(schema_mappings={"HR_DB": "hr_clean"}),
        OverridesConfig(datatype_overrides={"xmltype": "text"}),
        OverridesConfig(model_name_overrides={"dim_orders": "fct_orders"}),
        OverridesConfig(layer_overrides={"dim_orders": "intermediate"}),
        OverridesConfig(materialization_overrides={"dim_orders": "incremental"}),
        OverridesConfig(session_variants={"HR/m_orders": "s_m_orders_daily"}),
        OverridesConfig(run_id_var="workflow_run_id"),
    ]
    hashes = [compute_overrides_sha256(v) for v in variants]
    assert all(h != empty_none for h in hashes)
    assert len(set(hashes)) == len(variants)


def test_verify_approval_enforces_status_and_all_three_seals() -> None:
    prop = _sample_proposal(source_sha256="1" * 64)
    ov = OverridesConfig(run_id_var="workflow_run_id")

    err_prop = verify_approval(prop, expected_source_sha256="1" * 64, overrides=ov)
    assert err_prop is not None and "PROPOSED" in err_prop

    sealed, seal = seal_proposal(prop, overrides=ov, approved_by="alice")
    assert isinstance(seal, ApprovalSeal) and seal.is_complete()
    assert verify_approval(sealed, expected_source_sha256="1" * 64, overrides=ov) is None

    modified = sealed.model_copy(update={"approval_status": "MODIFIED"})
    err_mod = verify_approval(modified, expected_source_sha256="1" * 64, overrides=ov)
    assert err_mod is not None and "MODIFIED" in err_mod

    unsealed = prop.model_copy(update={"approval_status": "APPROVED"})
    err_unsealed = verify_approval(unsealed, expected_source_sha256="1" * 64, overrides=None)
    assert err_unsealed is not None and "plan_sha256" in err_unsealed

    err_src = verify_approval(sealed, expected_source_sha256="2" * 64, overrides=ov)
    assert err_src is not None and "source_sha256" in err_src

    tampered_plan = sealed.model_copy(
        update={
            "models": [
                sealed.models[0],
                sealed.models[1].model_copy(update={"materialization": "incremental"}),
            ]
        }
    )
    err_plan = verify_approval(tampered_plan, expected_source_sha256="1" * 64, overrides=ov)
    assert err_plan is not None and "plan_sha256" in err_plan

    err_ov_diff = verify_approval(
        sealed,
        expected_source_sha256="1" * 64,
        overrides=OverridesConfig(run_id_var="other_run_id"),
    )
    assert err_ov_diff is not None and "overrides_sha256" in err_ov_diff
    err_ov_none = verify_approval(sealed, expected_source_sha256="1" * 64, overrides=None)
    assert err_ov_none is not None and "overrides_sha256" in err_ov_none


def test_write_proposal_guarded_preserves_reviewed_and_resets_on_force(tmp_path: Path) -> None:
    target = tmp_path / "proposals" / "hr__wf_daily__deadbeef.yml"
    prop_v1 = _sample_proposal(source_sha256="1" * 64)
    prop_v2 = _sample_proposal(source_sha256="2" * 64)

    assert write_proposal_guarded(prop_v1, target) == "WRITTEN"
    assert load_proposals(target)[0].source_sha256 == "1" * 64

    assert write_proposal_guarded(prop_v2, target) == "WRITTEN"
    assert load_proposals(target)[0].source_sha256 == "2" * 64

    sealed, _ = seal_proposal(
        prop_v2,
        approved_by="alice",
        approved_at="2026-12-13T10:00:00+00:00",
        approval_note="LGTM",
    )
    assert write_proposal_guarded(sealed, target) == "WRITTEN"
    approved_bytes = target.read_bytes()

    prop_v3 = _sample_proposal(source_sha256="3" * 64)
    assert write_proposal_guarded(prop_v3, target, force=False) == "PRESERVED_REVIEWED"
    assert target.read_bytes() == approved_bytes

    modified = sealed.model_copy(
        update={"approval_status": "MODIFIED", "plan_sha256": "", "overrides_sha256": ""}
    )
    target.write_text(
        yaml.safe_dump(modified.model_dump(mode="json"), sort_keys=False), encoding="utf-8"
    )
    modified_bytes = target.read_bytes()
    assert write_proposal_guarded(prop_v3, target, force=False) == "PRESERVED_REVIEWED"
    assert target.read_bytes() == modified_bytes

    forced_prop = sealed.model_copy(update={"source_sha256": "4" * 64})
    assert write_proposal_guarded(forced_prop, target, force=True) == "WRITTEN"
    reset = load_proposals(target)[0]
    assert reset.approval_status == "PROPOSED"
    assert reset.source_sha256 == "4" * 64
    assert reset.plan_sha256 == ""
    assert reset.overrides_sha256 == ""
    assert reset.approved_by is None
    assert reset.approved_at is None
    assert reset.approval_note is None


def test_cli_propose_same_named_workflows_across_folders_never_overwrite(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"

    m_a = _make_mapping(
        folder="FolderA",
        name="m_orders_a",
        target_name="DIM_ORDERS_A",
        source_sha256="a" * 64,
        source_table="SRC_ORDERS_A",
    )
    m_b = _make_mapping(
        folder="FolderB",
        name="m_orders_b",
        target_name="DIM_ORDERS_B",
        source_sha256="b" * 64,
        source_table="SRC_ORDERS_B",
    )
    wf_a = _make_workflow(
        folder="FolderA",
        workflow_name="wf_daily",
        mapping_name="m_orders_a",
        source_sha256="a" * 64,
    )
    wf_b = _make_workflow(
        folder="FolderB",
        workflow_name="wf_daily",
        mapping_name="m_orders_b",
        source_sha256="b" * 64,
    )
    write_ir_directory(ir_dir, [m_a, m_b], [wf_a, wf_b])

    rc_prop = main(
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
    assert rc_prop == 0
    prop_out = json.loads(capsys.readouterr().out)
    assert len(prop_out["proposals"]) == 2

    expected_files = {
        f"{stable_stem('FolderA', 'wf_daily')}.yml",
        f"{stable_stem('FolderB', 'wf_daily')}.yml",
    }
    actual_files = {p.name for p in prop_dir.glob("*.yml")}
    assert actual_files == expected_files

    loaded = load_proposals(prop_dir)
    assert len(loaded) == 2
    assert {p.folder_name for p in loaded} == {"FolderA", "FolderB"}
    assert len({p.proposal_id for p in loaded}) == 2
    assert len({str(p.cosmos_dag_path) for p in loaded}) == 2

    single_file = tmp_path / "single.yml"
    rc_collide = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(single_file),
            "--state-db",
            str(state_db),
        ]
    )
    err_collide = capsys.readouterr().err
    assert rc_collide == 1
    assert "collision" in err_collide.lower()
    assert not single_file.exists()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice.reviewer",
        )
        == 0
    )
    capsys.readouterr()

    rc_conv = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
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
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out
    assert conv_out["cosmos_dags_emitted"] == 2
    with StateLedger(state_db) as ledger:
        latest = ledger.latest_proposals()
        assert len(latest) == 2
        assert all(r["approval_status"] == "APPROVED" for r in latest)


def test_cli_propose_preserves_approved_and_modified_unless_force(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    m = _make_mapping(
        folder="HR",
        name="m_orders",
        target_name="DIM_ORDERS",
        source_sha256="a" * 64,
    )
    wf = _make_workflow(
        folder="HR",
        workflow_name="wf_orders",
        mapping_name="m_orders",
        source_sha256="a" * 64,
    )
    write_ir_directory(ir_dir, [m], [wf])

    assert (
        main(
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
        == 0
    )
    capsys.readouterr()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--note",
                "Wave 1 signoff",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice.reviewer",
        )
        == 0
    )
    capsys.readouterr()

    prop_file = next(prop_dir.glob("*.yml"))
    approved_snapshot = prop_file.read_text(encoding="utf-8")

    rc_reprop = main(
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
    cap_reprop = capsys.readouterr()
    assert rc_reprop == 0
    reprop_payload = json.loads(cap_reprop.out)
    assert reprop_payload["write_status"] == "PRESERVED_REVIEWED"
    assert "preserved reviewed proposal" in cap_reprop.err
    assert prop_file.read_text(encoding="utf-8") == approved_snapshot

    with StateLedger(state_db) as ledger:
        latest = ledger.latest_proposals()
        assert len(latest) == 1
        assert latest[0]["approval_status"] == "APPROVED"
        assert latest[0]["approved_by"] == "alice.reviewer"

    assert (
        main(
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--status",
                "MODIFIED",
                "--note",
                "Adjusted layer",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    modified_snapshot = prop_file.read_text(encoding="utf-8")
    mod_data = load_yaml_strict(prop_file)
    assert mod_data["approval_status"] == "MODIFIED"
    assert mod_data["plan_sha256"] == ""
    assert mod_data["overrides_sha256"] == ""

    rc_reprop_mod = main(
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
    cap_mod = capsys.readouterr()
    assert rc_reprop_mod == 0
    assert json.loads(cap_mod.out)["write_status"] == "PRESERVED_REVIEWED"
    assert prop_file.read_text(encoding="utf-8") == modified_snapshot

    rc_force = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--force",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    cap_force = capsys.readouterr()
    assert rc_force == 0
    assert json.loads(cap_force.out)["write_status"] == "WRITTEN"

    reset_prop = load_proposals(prop_file)[0]
    assert reset_prop.approval_status == "PROPOSED"
    assert reset_prop.approved_by is None
    assert reset_prop.approved_at is None
    assert reset_prop.approval_note is None
    assert reset_prop.plan_sha256 == ""
    assert reset_prop.overrides_sha256 == ""
    assert reset_prop.source_sha256 != ""

    with StateLedger(state_db) as ledger:
        latest = ledger.latest_proposals()
        assert len(latest) == 1
        assert latest[0]["approval_status"] == "PROPOSED"
        assert latest[0]["approved_by"] is None


def test_cli_convert_refuses_modified_unsealed_and_all_seal_mismatches(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    m_v1 = _make_mapping(
        folder="FIN",
        name="m_orders",
        target_name="DIM_ORDERS",
        source_sha256="1" * 64,
    )
    wf_v1 = _make_workflow(
        folder="FIN",
        workflow_name="wf_orders",
        mapping_name="m_orders",
        source_sha256="1" * 64,
    )
    write_ir_directory(ir_dir, [m_v1], [wf_v1])

    assert (
        main(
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
        == 0
    )
    capsys.readouterr()
    prop_file = next(prop_dir.glob("*.yml"))

    def _run_convert(
        dbt_name: str,
        *,
        overrides_path: Path | None = None,
        extra: list[str] | None = None,
    ) -> tuple[int, dict[str, object], Path]:
        dbt_dir = tmp_path / dbt_name
        argv = [
            "convert",
            "--proposal",
            str(prop_dir),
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
        if overrides_path is not None:
            argv.extend(["--overrides", str(overrides_path)])
        if extra:
            argv.extend(extra)
        rc = main(argv)
        out = json.loads(capsys.readouterr().out)
        return rc, out, dbt_dir

    raw = load_yaml_strict(prop_file)
    raw["approval_status"] = "APPROVED"
    prop_file.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    rc, out, dbt_dir = _run_convert("dbt_unsealed")
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert out["diagnostics"][0]["code"] == "INF-GEN-007"
    assert "plan_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    assert (
        main(
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--status",
                "MODIFIED",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    rc, out, dbt_dir = _run_convert("dbt_modified")
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert out["diagnostics"][0]["code"] == "INF-GEN-007"
    assert "MODIFIED" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice",
        )
        == 0
    )
    app_out = json.loads(capsys.readouterr().out)
    assert app_out["proposals"][0]["source_sha256"]
    assert app_out["proposals"][0]["plan_sha256"]
    assert app_out["proposals"][0]["overrides_sha256"] == compute_overrides_sha256(None)

    rc, out, dbt_dir = _run_convert("dbt_ok_no_ov")
    assert rc == 0, out
    assert out["status"] == "PASS"
    assert (dbt_dir / "models" / "marts" / "fin" / "dim_orders.sql").is_file()

    ov1 = tmp_path / "ov1.yml"
    ov1.write_text(yaml.safe_dump({"run_id_var": "workflow_run_id"}), encoding="utf-8")
    rc, out, dbt_dir = _run_convert("dbt_unapproved_ov", overrides_path=ov1)
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert out["diagnostics"][0]["code"] == "INF-GEN-007"
    assert "overrides_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--overrides",
                str(ov1),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice",
        )
        == 0
    )
    app_ov_out = json.loads(capsys.readouterr().out)
    assert app_ov_out["proposals"][0]["overrides_sha256"] == compute_overrides_sha256(
        load_overrides(ov1)
    )

    rc, out, dbt_dir = _run_convert("dbt_ok_with_ov1", overrides_path=ov1)
    assert rc == 0, out

    rc, out, dbt_dir = _run_convert("dbt_dropped_ov")
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert "overrides_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    ov1.write_text(
        yaml.safe_dump(
            {"run_id_var": "workflow_run_id", "datatype_overrides": {"xmltype": "text"}}
        ),
        encoding="utf-8",
    )
    rc, out, dbt_dir = _run_convert("dbt_edited_ov", overrides_path=ov1)
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert "overrides_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--overrides",
                str(ov1),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice",
        )
        == 0
    )
    capsys.readouterr()

    tampered = load_yaml_strict(prop_file)
    for mspec in tampered["models"]:
        if mspec["model_name"] == "dim_orders":
            mspec["materialization"] = "incremental"
    prop_file.write_text(yaml.safe_dump(tampered, sort_keys=False), encoding="utf-8")

    rc, out, dbt_dir = _run_convert("dbt_tampered_plan", overrides_path=ov1)
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert out["diagnostics"][0]["code"] == "INF-GEN-007"
    assert "plan_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--overrides",
                str(ov1),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice",
        )
        == 0
    )
    capsys.readouterr()

    m_v2 = _make_mapping(
        folder="FIN",
        name="m_orders",
        target_name="DIM_ORDERS",
        source_sha256="9" * 64,
    )
    wf_v2 = _make_workflow(
        folder="FIN",
        workflow_name="wf_orders",
        mapping_name="m_orders",
        source_sha256="9" * 64,
    )
    write_ir_directory(ir_dir, [m_v2], [wf_v2])

    rc, out, dbt_dir = _run_convert("dbt_stale_source", overrides_path=ov1)
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert out["diagnostics"][0]["code"] == "INF-GEN-007"
    assert "source_sha256" in out["diagnostics"][0]["message"]
    assert not dbt_dir.exists()


def test_source_sha256_detects_shared_mapplet_change(tmp_path: Path) -> None:
    mp_v1 = MappletIR(
        source_file="shared.xml",
        source_sha256="a" * 64,
        folder_name="SHARED",
        mapplet_name="mplt_clean",
    )
    mp_v2 = mp_v1.model_copy(update={"source_sha256": "b" * 64})
    m = _make_mapping(
        folder="FIN",
        name="m_orders",
        target_name="DIM_ORDERS",
        source_sha256="1" * 64,
        reused_mapplets=["mplt_clean"],
    )
    wf = _make_workflow(
        folder="FIN",
        workflow_name="wf_orders",
        mapping_name="m_orders",
        source_sha256="1" * 64,
    )
    h1 = compute_source_sha256(workflow=wf, mappings=[m], mapplets=[mp_v1])
    h2 = compute_source_sha256(workflow=wf, mappings=[m], mapplets=[mp_v2])
    assert h1 and h2 and h1 != h2


def test_approve_refuses_ungrounded_proposal_without_source_sha256(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    prop_file = tmp_path / "ungrounded.yml"
    prop = HierarchyProposal(
        proposal_id="prop_ungrounded",
        workflow_name="wf_ungrounded",
        folder_name="HR",
        approval_status="PROPOSED",
        source_sha256="",
    )
    prop_file.write_text(
        yaml.safe_dump(prop.model_dump(mode="json"), sort_keys=False), encoding="utf-8"
    )
    rc = cli_approve(
        main,
        [
            "approve",
            "--proposal",
            str(prop_file),
            "--state-db",
            str(tmp_path / "state.db"),
        ],
        principal="alice",
    )
    out = capsys.readouterr().out
    assert rc == 1
    assert "source_sha256" in out
    assert load_proposals(prop_file)[0].approval_status == "PROPOSED"


def test_convert_refuses_modified_and_never_records_it_as_approved(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"

    m = _make_mapping(
        folder="FIN",
        name="m_orders",
        target_name="DIM_ORDERS",
        source_sha256="1" * 64,
    )
    wf = _make_workflow(
        folder="FIN",
        workflow_name="wf_orders",
        mapping_name="m_orders",
        source_sha256="1" * 64,
    )
    write_ir_directory(ir_dir, [m], [wf])

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    assert (
        main(
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--status",
                "MODIFIED",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    convert = [
        "convert",
        "--proposal",
        str(prop_dir),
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
    with pytest.raises(SystemExit):
        main([*convert, "--accept-unapproved"])
    assert main(convert) == 1
    capsys.readouterr()
    assert not dbt_dir.exists()

    with StateLedger(state_db) as ledger:
        latest = ledger.latest_proposals()
        assert len(latest) == 1
        assert latest[0]["approval_status"] == "MODIFIED"


def test_docs_document_unified_modified_and_seal_rule() -> None:
    skill_md = (SKILL_ROOT / "SKILL.md").read_text(encoding="utf-8")
    overrides_md = (SKILL_ROOT / "references" / "overrides.md").read_text(encoding="utf-8")
    for text in (skill_md, overrides_md):
        assert "PROPOSED" in text
        assert "MODIFIED" in text
        assert "APPROVED" in text
        assert "source_sha256" in text
        assert "plan_sha256" in text
        assert "overrides_sha256" in text
        assert "pending re-approval" in text
