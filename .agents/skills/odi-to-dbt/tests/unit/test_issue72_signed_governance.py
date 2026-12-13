from __future__ import annotations

import json
import shutil
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pytest
import yaml
from dbt_stand_in import replayed_dbt
from signing_helpers import (
    APPROVER,
    OUTSIDER,
    SIGNER,
    SIGNER_PRINCIPAL,
    cli_approve,
    cli_signoff,
)

from odi2dbt.cli import build_parser, main
from odi2dbt.core import human_signature
from odi2dbt.core.approval import approval_request_path, seal_proposal, write_yaml_atomic
from odi2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    SignatureError,
    canonical_payload,
    text_sha256,
)
from odi2dbt.ingest.normalizer import write_corpus_manifest, write_ir_json
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.reconcile.runner import reconcile_config_digest
from odi2dbt.state.ledger import GENESIS_HASH, StateLedger, _decision_row_hash

MART = "dim_party"


def _mapping() -> MappingIR:
    def attr(name: str, datatype: str, length: int, **kw: object) -> AttributeIR:
        return AttributeIR(attr_id=f"a_{name}", name=name, datatype=datatype, length=length, **kw)

    return MappingIR(
        source_file="party.xml",
        source_sha256="b" * 64,
        project_name="PRJ",
        folder_name="SALES",
        mapping_name="MAP_PARTY",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="S1",
                name="SRC_PARTY",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW_SRC",
                table_name="SRC_PARTY",
                attributes=[
                    attr("PARTY_ID", "NUMBER", 10, is_pk=True),
                    attr("FULL_NAME", "VARCHAR2", 50),
                ],
            ),
            ComponentIR(
                comp_id="T1",
                name="DIM_PARTY",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW_TGT",
                table_name="DIM_PARTY",
                attributes=[
                    attr("PARTY_ID", "NUMBER", 10, is_pk=True, expression="SRC_PARTY.PARTY_ID"),
                    attr("FULL_NAME", "VARCHAR2", 50, expression="UPPER(SRC_PARTY.FULL_NAME)"),
                ],
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Insert",
                        options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
                    )
                ],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_PARTY", from_cp="OUT", to_comp="DIM_PARTY", to_cp="IN"),
        ],
    )


@dataclass
class Pipeline:
    root: Path
    ir_dir: Path
    proposals: Path
    dbt_dir: Path
    state_db: Path
    duckdb_path: Path
    recon_cfg: Path
    cycle: int = 0

    def st(self) -> list[str]:
        return ["--state-db", str(self.state_db)]


def _run(capsys: pytest.CaptureFixture[str], argv: list[str]) -> tuple[int, dict]:
    rc = main([*argv, "--format", "json"])
    out = capsys.readouterr().out
    return rc, (json.loads(out) if out.strip().startswith("{") else {})


def _propose(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Pipeline:
    p = Pipeline(
        root=tmp_path,
        ir_dir=tmp_path / "ir",
        proposals=tmp_path / "proposals",
        dbt_dir=tmp_path / "dbt",
        state_db=tmp_path / "state" / "state.db",
        duckdb_path=tmp_path / "parity.duckdb",
        recon_cfg=tmp_path / "reconcile_config.yml",
    )
    write_ir_json(p.ir_dir / "mappings" / "m_party.json", _mapping().model_dump_json(indent=2))
    write_corpus_manifest(
        p.ir_dir / "manifest.json",
        CorpusManifest(run_id="r_seed", files_parsed=1, mappings=["m_party.json"]),
    )
    rc, out = _run(
        capsys,
        [
            "propose",
            "--ir-dir",
            str(p.ir_dir),
            "--out-proposal",
            str(p.proposals),
            "--target-dialect",
            "duckdb",
            *p.st(),
        ],
    )
    assert rc == 0, out
    return p


def _approve_argv(p: Pipeline, target: Path | None = None) -> list[str]:
    return [
        "approve",
        "--proposal",
        str(target or p.proposals),
        "--ir-dir",
        str(p.ir_dir),
        *p.st(),
    ]


def _convert(p: Pipeline, capsys: pytest.CaptureFixture[str], *extra: str) -> tuple[int, dict]:
    return _run(
        capsys,
        [
            "convert",
            "--proposal",
            str(p.proposals),
            "--ir-dir",
            str(p.ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(p.dbt_dir),
            *extra,
            *p.st(),
        ],
    )


def _validate(
    p: Pipeline, capsys: pytest.CaptureFixture[str], dbt_dir: Path | None = None
) -> tuple[int, dict]:
    return _run(
        capsys,
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir or p.dbt_dir),
            "--ir-dir",
            str(p.ir_dir),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            "--dbt-compile",
            *p.st(),
        ],
    )


def _reconcile(
    p: Pipeline, capsys: pytest.CaptureFixture[str], *, with_dbt_dir: bool = True
) -> tuple[int, dict]:
    p.cycle += 1
    con = duckdb.connect(str(p.duckdb_path))
    for schema in ("legacy", "dbt_target"):
        con.execute(f"INSERT INTO {schema}.{MART} VALUES ({100 + p.cycle}, 'D{p.cycle}')")
    con.close()
    extra = ["--dbt-dir", str(p.dbt_dir)] if with_dbt_dir else []
    return _run(
        capsys,
        [
            "reconcile",
            "--config",
            str(p.recon_cfg),
            "--cycle-id",
            f"2026-12-{p.cycle:02d}",
            *extra,
            *p.st(),
        ],
    )


def _signoff(
    p: Pipeline, capsys: pytest.CaptureFixture[str], *, principal: str = SIGNER_PRINCIPAL
) -> tuple[int, dict]:
    argv = ["signoff", "--model", MART, "--wave", "w1", *p.st(), "--format", "json"]
    rc = cli_signoff(main, argv, principal=principal)
    return rc, json.loads(capsys.readouterr().out)


def _reasons(out: dict) -> str:
    return " ".join(str(r.get("reason", "")) for r in out.get("refused", []))


def _status(p: Pipeline, capsys: pytest.CaptureFixture[str]) -> dict:
    return _run(capsys, ["status", "--wave", "w1", *p.st()])[1]


def _model_status(out: dict) -> dict:
    return next(r for r in out.get("signoffs", []) if r["model_name"] == MART)


def _write_parity_db(p: Pipeline) -> None:
    con = duckdb.connect(str(p.duckdb_path))
    con.execute("CREATE SCHEMA legacy; CREATE SCHEMA dbt_target;")
    for schema in ("legacy", "dbt_target"):
        con.execute(
            f"CREATE TABLE {schema}.{MART} AS SELECT * FROM (VALUES (1, 'A'), (2, 'B')) "
            "t(party_id, full_name)"
        )
    con.close()
    p.recon_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "dialect": "duckdb",
                "duckdb_path": str(p.duckdb_path),
                "tables": [
                    {
                        "model_name": MART,
                        "source_table": f"legacy.{MART}",
                        "target_table": f"dbt_target.{MART}",
                        "join_columns": ["party_id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )


def _approved_pipeline(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Pipeline:
    p = _propose(tmp_path, capsys)
    assert cli_approve(main, _approve_argv(p)) == 0
    capsys.readouterr()
    rc, out = _convert(p, capsys)
    assert rc == 0, out
    _write_parity_db(p)
    return p


def _mart_sql(p: Pipeline) -> Path:
    found = sorted(p.dbt_dir.rglob(f"marts/**/{MART}.sql"))
    assert found, "mart model not generated"
    return found[0]


def _verified_pipeline(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Pipeline:
    p = _approved_pipeline(tmp_path, capsys)
    rc, out = _validate(p, capsys)
    assert rc == 0, out
    assert (out["dbt_parse_status"], out["dbt_compile_status"]) == ("PASS", "PASS"), out
    for _ in range(2):
        rc, out = _reconcile(p, capsys)
        assert rc == 0, out
    rc, out = _signoff(p, capsys)
    assert rc == 0 and out["status"] == "VERIFIED", out
    return p


def _hand_edit(sql: str) -> str:
    return sql.replace("select", "select /* edited */", 1)


def _proposal_file(p: Pipeline) -> Path:
    return sorted(p.proposals.glob("*.yml"))[0]


def test_signed_pipeline_verifies_and_records_principals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dbt_runs = replayed_dbt(monkeypatch, replay=False)
    p = _verified_pipeline(tmp_path, capsys)
    assert dbt_runs == ["real", "real"]
    status = _status(p, capsys)
    row = _model_status(status)
    assert row["status"] == "VERIFIED"
    assert row["signed_off_by"] == SIGNER_PRINCIPAL
    assert status["ledger_integrity"] == "OK"
    with StateLedger(p.state_db) as ledger:
        kinds = [r[0] for r in ledger._conn.execute("SELECT kind FROM decisions ORDER BY seq")]
        assert kinds[-1] == "signoff" and "approval" in kinds
        assert ledger.decision_chain_problems() == []
        manifest = ledger.list_signoffs(model_name=MART)[0]["manifest"]
        assert manifest["dbt_dir"] == str(p.dbt_dir.resolve())
        assert manifest["target_dialect"] == "duckdb"
        config_sha = reconcile_config_digest(p.recon_cfg).sha256
        assert manifest["reconcile_config_sha256"] == config_sha
        assert {ledger.reconcile_config_hash(r) for r in manifest["reconcile_run_ids"]} == {
            config_sha
        }
        paths = {f["path"] for f in manifest["files"]}
        assert _mart_sql(p).relative_to(p.dbt_dir).as_posix() in paths
        assert {a["principal"] for a in manifest["approvals"]} == {APPROVER}
    assert HierarchyProposal.from_yaml(_proposal_file(p)).approved_by == APPROVER


def test_signoff_shows_the_bound_reconcile_config_hash_and_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    p = _approved_pipeline(tmp_path, capsys)
    assert _validate(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    digest = reconcile_config_digest(p.recon_cfg)
    state_db = str(p.state_db.resolve())

    rc, waiting = _run(capsys, ["signoff", "--model", MART, "--wave", "w1", *p.st()])
    assert rc == 1 and waiting["status"] == "SIGNATURE_REQUIRED", waiting
    (row,) = waiting["models"]
    assert row["reconcile_config_sha256"] == digest.sha256
    assert row["reconcile_config_stored_in"] == (
        f"{state_db} table reconcile_configs (key run_id); "
        f"reconcile --config {p.recon_cfg}"
    )
    request = json.loads(Path(waiting["request"]).read_text(encoding="utf-8"))
    (signed,) = request["models"]
    assert signed["reconcile_config_sha256"] == digest.sha256
    assert signed["reconcile_config_stored_in"] == {
        "state_db": state_db,
        "table": "reconcile_configs",
        "run_ids": signed["reconcile_run_ids"],
        "config_paths": [str(p.recon_cfg)],
    }
    assert len(signed["reconcile_run_ids"]) == 2
    with StateLedger(p.state_db) as ledger:
        for run_id in signed["reconcile_run_ids"]:
            stored = ledger.reconcile_run_config(run_id)
            assert stored is not None
            assert stored["config_sha256"] == digest.sha256
            assert stored["config_json"] == digest.canonical_json

    rc, done = _signoff(p, capsys)
    assert rc == 0 and done["status"] == "VERIFIED", done
    (verified,) = done["signoffs"]
    assert verified["reconcile_config_sha256"] == digest.sha256
    assert verified["reconcile_config_stored_in"] == row["reconcile_config_stored_in"]

    first = signed["reconcile_run_ids"][-1]
    con = sqlite3.connect(p.state_db)
    con.execute(
        "UPDATE reconcile_configs SET config_json = '{}', config_sha256 = ? WHERE run_id = ?",
        ("f" * 64, first),
    )
    con.commit()
    con.close()
    with StateLedger(p.state_db) as ledger:
        (status,) = ledger.list_signoff_status([MART])
    assert status["status"] == "INVALIDATED"
    assert f"stored reconcile config changed after sign-off for run(s): {first}" in (
        status["reason"]
    )


def test_approve_records_nothing_until_an_allowed_person_signs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    p = _propose(tmp_path, capsys)
    prop_file = _proposal_file(p)
    before = prop_file.read_text(encoding="utf-8")

    rc, out = _run(capsys, _approve_argv(p, prop_file))
    assert rc == 1 and out["status"] == "SIGNATURE_REQUIRED" and out["recorded"] is False
    request = approval_request_path(prop_file)
    assert request.is_file() and out["proposals"][0]["request"] == str(request)
    assert prop_file.read_text(encoding="utf-8") == before

    SIGNER.sign_file(request, APPROVAL_NAMESPACE, OUTSIDER)
    rc, out = _run(capsys, _approve_argv(p, prop_file))
    assert rc == 1 and out["status"] == "REFUSED"
    assert "not listed in allowed_signers" in out["proposals"][0]["reason"]

    SIGNER.sign_file(request, SIGNOFF_NAMESPACE, APPROVER)
    rc, out = _run(capsys, _approve_argv(p, prop_file))
    assert rc == 1 and "namespace" in out["proposals"][0]["reason"]
    assert prop_file.read_text(encoding="utf-8") == before
    with StateLedger(p.state_db) as ledger:
        assert ledger._conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0] == 0

    SIGNER.sign_file(request, APPROVAL_NAMESPACE, APPROVER)
    rc, out = _run(capsys, _approve_argv(p, prop_file))
    assert rc == 0 and out["recorded"] is True
    assert out["proposals"][0]["approved_by"] == APPROVER


def test_convert_refuses_forged_proposal_and_recomputed_seal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    p = _propose(tmp_path, capsys)
    prop_file = _proposal_file(p)
    prop = HierarchyProposal.from_yaml(prop_file)

    write_yaml_atomic(prop_file, seal_proposal(prop, approved_by="alice").to_yaml())
    rc, out = _convert(p, capsys)
    assert rc == 1
    assert "ODI-GEN-010" in {d["code"] for d in out["diagnostics"]}
    assert not p.dbt_dir.exists() or not any(p.dbt_dir.rglob(f"{MART}.sql"))

    assert cli_approve(main, _approve_argv(p)) == 0
    capsys.readouterr()
    approved = HierarchyProposal.from_yaml(prop_file)
    edited = approved.model_copy(
        update={
            "models": [
                m.model_copy(
                    update={"materialization": "view" if m.materialization != "view" else "table"}
                )
                if m.layer == "marts"
                else m
                for m in approved.models
            ]
        }
    )
    assert edited.to_yaml() != approved.to_yaml()
    resealed = seal_proposal(
        edited, approved_by=approved.approved_by, approved_at=approved.approved_at
    ).model_copy(
        update={
            "ir_sha256": approved.ir_sha256,
            "approval_signature": approved.approval_signature,
        }
    )
    write_yaml_atomic(prop_file, resealed.to_yaml())
    rc, out = _convert(p, capsys)
    assert rc == 1
    messages = " ".join(d["message"] for d in out["diagnostics"])
    assert "signature" in messages and "does not verify" in messages

    forged_sig = SIGNER.sign_text("anything", APPROVAL_NAMESPACE, OUTSIDER)
    write_yaml_atomic(
        prop_file, approved.model_copy(update={"approval_signature": forged_sig}).to_yaml()
    )
    rc, out = _convert(p, capsys)
    assert rc == 1 and "ODI-GEN-010" in {d["code"] for d in out["diagnostics"]}

    write_yaml_atomic(prop_file, approved.model_copy(update={"approved_by": "bob"}).to_yaml())
    rc, out = _convert(p, capsys)
    assert rc == 1 and "does not match the signer" in json.dumps(out)


def test_convert_refuses_ir_json_edited_after_approval(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    p = _propose(tmp_path, capsys)
    assert cli_approve(main, _approve_argv(p)) == 0
    capsys.readouterr()
    mapping_json = p.ir_dir / "mappings" / "m_party.json"
    text = mapping_json.read_text(encoding="utf-8")
    edited = text.replace("UPPER(SRC_PARTY.FULL_NAME)", "LOWER(SRC_PARTY.FULL_NAME)", 1)
    assert edited != text
    mapping_json.write_text(edited, encoding="utf-8")
    rc, out = _convert(p, capsys)
    assert rc == 1
    assert "ir_sha256 mismatch" in " ".join(d["message"] for d in out["diagnostics"])
    assert not p.dbt_dir.exists() or not any(p.dbt_dir.rglob(f"{MART}.sql"))


def test_inserted_or_edited_ledger_rows_never_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    p = _approved_pipeline(tmp_path, capsys)
    assert _validate(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0

    con = sqlite3.connect(p.state_db)
    con.execute(
        "CREATE TABLE signoffs (signoff_id TEXT, model_name TEXT, wave TEXT, "
        "signed_off_by TEXT, signed_off_at TEXT, reconcile_run_ids_json TEXT)"
    )
    con.execute("INSERT INTO signoffs VALUES ('x', ?, 'w1', 'qa', '2026-01-01', '[]')", (MART,))
    payload = canonical_payload(
        {"kind": "signoff", "tool": "odi2dbt", "wave": "w1", "models": [{"model": MART}]}
    )
    row = {
        "seq": con.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM decisions").fetchone()[0],
        "kind": "signoff",
        "subject": "w1",
        "payload": payload,
        "payload_sha256": text_sha256(payload),
        "signature": SIGNER.sign_text(payload, SIGNOFF_NAMESPACE, OUTSIDER),
        "principal": SIGNER_PRINCIPAL,
        "run_id": None,
        "recorded_at": "2026-01-01T00:00:00+00:00",
        "prev_hash": con.execute(
            "SELECT row_hash FROM decisions ORDER BY seq DESC LIMIT 1"
        ).fetchone()[0],
    }
    row["row_hash"] = _decision_row_hash(row)
    con.execute(
        "INSERT INTO decisions VALUES (:seq, :kind, :subject, :payload, :payload_sha256, "
        ":signature, :principal, :run_id, :recorded_at, :prev_hash, :row_hash)",
        row,
    )
    con.commit()
    con.close()
    status = _status(p, capsys)
    assert _model_status(status)["status"] == "INVALIDATED"
    assert "not trusted" in _model_status(status)["reason"]
    assert any("legacy 'signoffs'" in prob for prob in status["ledger_problems"])

    con = sqlite3.connect(p.state_db)
    con.execute("DELETE FROM decisions WHERE seq = ?", (row["seq"],))
    con.execute("UPDATE decisions SET principal = 'someone@else' WHERE seq = 1")
    con.commit()
    con.close()
    status = _status(p, capsys)
    assert status["ledger_integrity"] == "BROKEN"
    assert "ledger:decisions=BROKEN" in status["failing"]
    rc, out = _signoff(p, capsys)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "decision chain is broken" in _reasons(out)
    rc, out = _convert(p, capsys, "--force")
    assert rc == 1 and "decision chain is broken" in json.dumps(out)


def test_separation_of_duties_unless_policy_allows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    p = _approved_pipeline(tmp_path, capsys)
    assert _validate(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    rc, out = _signoff(p, capsys, principal=APPROVER)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "separation of duties" in _reasons(out)

    SIGNER.write_policy("allow_same_signer: true\n")
    rc, out = _signoff(p, capsys, principal=APPROVER)
    assert rc == 0 and out["status"] == "VERIFIED"


def test_no_unapproved_convert_flag_and_unapproved_conversions_cannot_be_signed_off(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(
            ["convert", "--proposal", "p.yml", "--target-dialect", "duckdb", "--accept-unapproved"]
        )
    assert exc.value.code == 2

    p = _approved_pipeline(tmp_path, capsys)
    con = sqlite3.connect(p.state_db)
    con.execute("UPDATE conversions SET approval_sha256 = NULL")
    con.commit()
    con.close()
    assert _validate(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    rc, out = _signoff(p, capsys)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "was not made from a signed approval" in _reasons(out)

    with StateLedger(p.state_db) as ledger:
        from signing_helpers import record_signed_approval

        other = record_signed_approval(ledger, ["OTHER/m_other"])
    con = sqlite3.connect(p.state_db)
    con.execute("UPDATE conversions SET approval_sha256 = ?", (other,))
    con.commit()
    con.close()
    rc, out = _signoff(p, capsys)
    assert rc == 1 and "does not cover" in _reasons(out)


def test_validate_on_another_dbt_dir_does_not_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    p = _approved_pipeline(tmp_path, capsys)
    clean_copy = tmp_path / "clean_copy"
    shutil.copytree(p.dbt_dir, clean_copy)
    mart = _mart_sql(p)
    mart.write_text(_hand_edit(mart.read_text(encoding="utf-8")), encoding="utf-8")
    rc, out = _validate(p, capsys)
    assert rc == 1
    assert "ODI-VAL-009" in {d["code"] for d in out["diagnostics"]}
    assert _validate(p, capsys, dbt_dir=clean_copy)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    rc, out = _signoff(p, capsys)
    assert rc == 1
    assert "latest validation run" in _reasons(out)


def test_file_change_after_signoff_invalidates_and_reconversion_needs_fresh_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replayed_dbt(monkeypatch)
    p = _verified_pipeline(tmp_path, capsys)
    mart = _mart_sql(p)
    original = mart.read_text(encoding="utf-8")

    mart.write_text(_hand_edit(original), encoding="utf-8")
    status = _status(p, capsys)
    row = _model_status(status)
    assert row["status"] == "INVALIDATED" and "changed after sign-off" in row["reason"]
    assert all(c["status"] != "VERIFIED" for c in status.get("conversions", []))

    mart.write_text(original, encoding="utf-8")
    assert _model_status(_status(p, capsys))["status"] == "VERIFIED"

    mart.write_text(_hand_edit(original), encoding="utf-8")
    rc, out = _validate(p, capsys)
    assert rc == 1 and "ODI-VAL-009" in {d["code"] for d in out["diagnostics"]}
    mart.write_text(original, encoding="utf-8")

    rc, _ = _convert(p, capsys, "--force")
    assert rc == 0
    assert _model_status(_status(p, capsys))["status"] == "INVALIDATED"
    rc, out = _signoff(p, capsys)
    assert rc == 1
    assert "older than conversion run" in _reasons(out)
    assert _validate(p, capsys)[0] == 0
    rc, out = _signoff(p, capsys)
    assert rc == 1 and "newer than conversion run" in _reasons(out)

    assert _reconcile(p, capsys, with_dbt_dir=False)[0] == 0
    rc, out = _signoff(p, capsys)
    assert rc == 1 and "recorded no dbt dir evidence" in _reasons(out)
    assert _reconcile(p, capsys)[0] == 0
    assert _reconcile(p, capsys)[0] == 0
    rc, out = _signoff(p, capsys)
    assert rc == 0 and out["status"] == "VERIFIED"


def test_trust_anchor_must_be_outside_the_agents_reach(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from signing_helpers import REAL_CHECK_PROTECTED

    own = tmp_path / "allowed_signers"
    own.write_text("x\n", encoding="utf-8")
    with pytest.raises(SignatureError, match="owned by the user that runs the CLI|as root"):
        REAL_CHECK_PROTECTED(own)

    monkeypatch.setattr(human_signature, "check_protected", REAL_CHECK_PROTECTED)
    with pytest.raises(SignatureError):
        human_signature.load_trust_anchor()

    monkeypatch.setenv(human_signature.TRUST_DIR_ENV, str(tmp_path / "missing"))
    monkeypatch.setattr(human_signature, "check_protected", lambda path: None)
    with pytest.raises(SignatureError, match="no allowed_signers file"):
        human_signature.load_trust_anchor()

    parser = build_parser()
    flags = {
        opt
        for action in parser._subparsers._group_actions
        for sub in action.choices.values()
        for sub_action in sub._actions
        for opt in sub_action.option_strings
    }
    assert not {f for f in flags if "trust" in f or "signers" in f or "unapproved" in f}
    assert "--by" not in flags


def test_decision_chain_detects_edit_removal_and_insert(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        payloads = [
            canonical_payload({"kind": "approval", "tool": "odi2dbt", "n": n}) for n in range(3)
        ]
        for payload in payloads:
            ledger.append_decision(
                kind="approval",
                subject="prop",
                payload=payload,
                signature=SIGNER.sign_text(payload, APPROVAL_NAMESPACE, APPROVER),
            )
        assert ledger.decision_chain_problems() == []
        first = dict(ledger._conn.execute("SELECT * FROM decisions WHERE seq = 1").fetchone())
        assert first["prev_hash"] == GENESIS_HASH

        with pytest.raises(SignatureError):
            ledger.append_decision(
                kind="approval",
                subject="prop",
                payload=payloads[0],
                signature=SIGNER.sign_text(payloads[0], APPROVAL_NAMESPACE, OUTSIDER),
            )

        ledger._conn.execute("UPDATE decisions SET subject = 'other' WHERE seq = 2")
        assert "row 2" in ledger.decision_chain_problems()[0]
        ledger._conn.execute("UPDATE decisions SET subject = 'prop' WHERE seq = 2")
        assert ledger.decision_chain_problems() == []
        ledger._conn.execute("DELETE FROM decisions WHERE seq = 2")
        assert "row 2 is missing" in ledger.decision_chain_problems()[0]
