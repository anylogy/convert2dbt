from __future__ import annotations

import io
import json
import shutil
import sqlite3
from collections.abc import Iterator
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pytest
import yaml
from signing_helpers import (
    APPROVER,
    OUTSIDER,
    SIGNER,
    SIGNER_PRINCIPAL,
    cli_approve,
    cli_signoff,
    enable_test_trust,
)

from inf2dbt.cli import build_parser, main
from inf2dbt.core import human_signature
from inf2dbt.core.approval import approval_request_path, seal_proposal, write_approved_proposal
from inf2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    SignatureError,
    canonical_payload,
    text_sha256,
)
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.models.proposal import HierarchyProposal
from inf2dbt.reconcile.query_builder import reconcile_config_digest
from inf2dbt.state.ledger import GENESIS_HASH, StateLedger, _decision_row_hash

MART = "dim_party"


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


def _pipeline(root: Path) -> Pipeline:
    return Pipeline(
        root=root,
        ir_dir=root / "ir",
        proposals=root / "proposals",
        dbt_dir=root / "dbt",
        state_db=root / "state" / "state.db",
        duckdb_path=root / "parity.duckdb",
        recon_cfg=root / "reconcile_config.yml",
    )


def _cli(argv: list[str]) -> tuple[int, str]:
    out = io.StringIO()
    with redirect_stdout(out), redirect_stderr(io.StringIO()):
        rc = main(argv)
    return rc, out.getvalue()


def _run(argv: list[str]) -> tuple[int, dict]:
    rc, out = _cli([*argv, "--format", "json"])
    return rc, (json.loads(out) if out.strip().startswith("{") else {})


def _ingest_propose(root: Path, xml: Path) -> Pipeline:
    p = _pipeline(root)
    assert _cli(["ingest", "--input", str(xml), "--out-ir", str(p.ir_dir), *p.st()])[0] == 0
    assert (
        _cli(
            [
                "propose",
                "--ir-dir",
                str(p.ir_dir),
                "--out-proposal",
                str(p.proposals),
                *p.st(),
            ]
        )[0]
        == 0
    )
    return p


def _approve(p: Pipeline, target: Path) -> int:
    with redirect_stdout(io.StringIO()):
        return cli_approve(main, ["approve", "--proposal", str(target), *p.st()])


def _convert(p: Pipeline, *extra: str) -> tuple[int, dict]:
    return _run(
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
            "--mode",
            "deterministic",
            *extra,
            *p.st(),
        ],
    )


def _validate(
    p: Pipeline, dbt_dir: Path | None = None, *, dbt_compile: bool = True
) -> tuple[int, dict]:
    return _run(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir or p.dbt_dir),
            "--ir-dir",
            str(p.ir_dir),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            *(["--dbt-compile"] if dbt_compile else []),
            *p.st(),
        ],
    )


def _reconcile(p: Pipeline, *, with_dbt_dir: bool = True) -> tuple[int, dict]:
    p.cycle += 1
    con = duckdb.connect(str(p.duckdb_path))
    for schema in ("legacy", "dbt_target"):
        con.execute(f"INSERT INTO {schema}.{MART} VALUES ({100 + p.cycle}, 'D{p.cycle}')")
    con.close()
    extra = ["--dbt-dir", str(p.dbt_dir)] if with_dbt_dir else []
    return _run(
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


def _signoff(p: Pipeline, *, principal: str = SIGNER_PRINCIPAL) -> tuple[int, dict]:
    argv = ["signoff", "--model", MART, "--wave", "w1", *p.st(), "--format", "json"]
    out = io.StringIO()
    with redirect_stdout(out):
        rc = cli_signoff(main, argv, principal=principal)
    return rc, json.loads(out.getvalue())


def _status(p: Pipeline) -> dict:
    rc, out = _run(["status", "--wave", "w1", *p.st()])
    assert rc == 0
    return out


def _model_status(out: dict) -> dict:
    return next(r for r in out.get("signoff_status", []) if r["model"] == MART)


def _write_parity_db(p: Pipeline) -> None:
    con = duckdb.connect(str(p.duckdb_path))
    con.execute("CREATE SCHEMA legacy; CREATE SCHEMA dbt_target;")
    for schema in ("legacy", "dbt_target"):
        con.execute(
            f"CREATE TABLE {schema}.{MART} AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) "
            "t(party_id, full_name)"
        )
    con.close()
    p.recon_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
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


def _approved_pipeline(root: Path, xml: Path) -> Pipeline:
    p = _ingest_propose(root, xml)
    assert _approve(p, p.proposals) == 0
    rc, out = _convert(p)
    assert rc == 0, out
    _write_parity_db(p)
    return p


def _mart_sql(p: Pipeline) -> Path:
    found = sorted(p.dbt_dir.rglob(f"marts/**/{MART}.sql"))
    assert found, "mart model not generated"
    return found[0]


@pytest.fixture(scope="module")
def _validated_template(
    tmp_path_factory: pytest.TempPathFactory, employees_numeric_key_xml_path: Path
) -> tuple[Path, Path]:
    base = tmp_path_factory.mktemp("issue72_validated")
    work, pristine = base / "work", base / "pristine"
    with pytest.MonkeyPatch.context() as mp:
        enable_test_trust(mp)
        p = _approved_pipeline(work, employees_numeric_key_xml_path)
        rc, out = _validate(p)
    assert rc == 0, out
    assert out["dbt_compile_status"] == "PASS", out
    shutil.copytree(work, pristine, symlinks=True)
    return work, pristine


@pytest.fixture
def validated(_validated_template: tuple[Path, Path]) -> Iterator[Pipeline]:
    work, pristine = _validated_template
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(pristine, work, symlinks=True)
    yield _pipeline(work)
    shutil.rmtree(work, ignore_errors=True)


def _reconcile_and_sign_off(p: Pipeline) -> None:
    for _ in range(2):
        rc, out = _reconcile(p)
        assert rc == 0, out
    rc, out = _signoff(p)
    assert rc == 0 and out["status"] == "VERIFIED", out


def test_signed_pipeline_verifies_and_records_principals(validated: Pipeline) -> None:
    p = validated
    _reconcile_and_sign_off(p)
    status = _status(p)
    row = _model_status(status)
    assert row["status"] == "VERIFIED"
    assert row["signed_off_by"] == SIGNER_PRINCIPAL
    assert status["ledger_integrity"] == "OK"
    with StateLedger(p.state_db) as ledger:
        kinds = [r[0] for r in ledger._conn.execute("SELECT kind FROM decisions ORDER BY seq")]
        assert kinds[-1] == "signoff" and "approval" in kinds
        assert ledger.decision_chain_problems() == []
        signoff = ledger.list_signoffs(model_name=MART)[0]
        manifest = signoff["manifest"]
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
    for prop in p.proposals.glob("*.yml"):
        assert HierarchyProposal.model_validate(load_yaml_strict(prop)).approved_by == APPROVER


def test_signoff_shows_the_bound_reconcile_config_hash_and_store(validated: Pipeline) -> None:
    p = validated
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0
    digest = reconcile_config_digest(p.recon_cfg)
    state_db = str(p.state_db.resolve())

    rc, waiting = _run(["signoff", "--model", MART, "--wave", "w1", *p.st()])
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

    rc, done = _signoff(p)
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
    tmp_path: Path, employees_numeric_key_xml_path: Path
) -> None:
    p = _ingest_propose(tmp_path, employees_numeric_key_xml_path)
    prop_file = sorted(p.proposals.glob("*.yml"))[0]
    before = prop_file.read_text(encoding="utf-8")

    rc, out = _run(["approve", "--proposal", str(prop_file), *p.st()])
    assert rc == 1 and out["status"] == "SIGNATURE_REQUIRED" and out["recorded"] is False
    request = approval_request_path(prop_file)
    assert request.is_file() and out["proposals"][0]["request"] == str(request)
    assert prop_file.read_text(encoding="utf-8") == before

    SIGNER.sign_file(request, APPROVAL_NAMESPACE, OUTSIDER)
    rc, out = _run(["approve", "--proposal", str(prop_file), *p.st()])
    assert rc == 1 and out["status"] == "REFUSED"
    assert "not listed in allowed_signers" in out["proposals"][0]["reason"]

    SIGNER.sign_file(request, SIGNOFF_NAMESPACE, APPROVER)
    rc, out = _run(["approve", "--proposal", str(prop_file), *p.st()])
    assert rc == 1 and "namespace" in out["proposals"][0]["reason"]
    assert prop_file.read_text(encoding="utf-8") == before
    with StateLedger(p.state_db) as ledger:
        assert ledger._conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0] == 0

    SIGNER.sign_file(request, APPROVAL_NAMESPACE, APPROVER)
    rc, out = _run(["approve", "--proposal", str(prop_file), *p.st()])
    assert rc == 0 and out["recorded"] is True
    assert out["proposals"][0]["approved_by"] == APPROVER


def test_convert_refuses_forged_proposal_and_recomputed_seal(
    tmp_path: Path, employees_numeric_key_xml_path: Path
) -> None:
    p = _ingest_propose(tmp_path, employees_numeric_key_xml_path)
    prop_file = sorted(p.proposals.glob("*.yml"))[0]
    prop = HierarchyProposal.model_validate(load_yaml_strict(prop_file))

    forged, _ = seal_proposal(prop, approved_by="alice")
    write_approved_proposal(forged, prop_file)
    rc, out = _convert(p)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "INF-GEN-007" in {d["code"] for d in out["diagnostics"]}
    assert not p.dbt_dir.exists() or not any(p.dbt_dir.rglob("*.sql"))

    assert _approve(p, prop_file) == 0
    approved = HierarchyProposal.model_validate(load_yaml_strict(prop_file))
    edited = approved.model_copy(update={"offload_tasks": ["s_extra_task"]})
    resealed, _ = seal_proposal(
        edited, approved_by=approved.approved_by, approved_at=approved.approved_at
    )
    resealed = resealed.model_copy(
        update={
            "ir_sha256": approved.ir_sha256,
            "approval_signature": approved.approval_signature,
        }
    )
    write_approved_proposal(resealed, prop_file)
    rc, out = _convert(p)
    assert rc == 1
    messages = " ".join(d["message"] for d in out["diagnostics"])
    assert "signature" in messages and "does not verify" in messages

    write_approved_proposal(approved, prop_file)
    forged_sig = SIGNER.sign_text("anything", APPROVAL_NAMESPACE, OUTSIDER)
    write_approved_proposal(
        approved.model_copy(update={"approval_signature": forged_sig}), prop_file
    )
    rc, out = _convert(p)
    assert rc == 1 and "INF-GEN-007" in {d["code"] for d in out["diagnostics"]}


def test_convert_refuses_ir_edited_after_approval(
    tmp_path: Path, employees_numeric_key_xml_path: Path
) -> None:
    p = _ingest_propose(tmp_path, employees_numeric_key_xml_path)
    assert _approve(p, p.proposals) == 0
    mapping_json = sorted((p.ir_dir / "mappings").glob("*.json"))[0]
    text = mapping_json.read_text(encoding="utf-8")
    edited = text.replace("LENGTH(department_nm)", "LENGTH(department_nm) * 2", 1)
    assert edited != text
    mapping_json.write_text(edited, encoding="utf-8")
    rc, out = _convert(p)
    assert rc == 1
    assert "ir_sha256 mismatch" in " ".join(d["message"] for d in out["diagnostics"])


def test_inserted_or_edited_ledger_rows_never_count(validated: Pipeline) -> None:
    p = validated
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0

    con = sqlite3.connect(p.state_db)
    con.execute(
        "CREATE TABLE signoffs (signoff_id TEXT, model_name TEXT, wave TEXT, "
        "signed_off_by TEXT, signed_off_at TEXT, reconcile_run_ids_json TEXT)"
    )
    con.execute(
        "INSERT INTO signoffs VALUES ('x', ?, 'w1', 'qa', '2026-01-01', '[]')", (MART,)
    )
    payload = canonical_payload(
        {"kind": "signoff", "tool": "inf2dbt", "wave": "w1", "models": [{"model": MART}]}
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
    status = _status(p)
    assert _model_status(status)["status"] == "INVALIDATED"
    assert "not trusted" in _model_status(status)["reason"]
    assert any("legacy 'signoffs'" in prob for prob in status["ledger_problems"])

    con = sqlite3.connect(p.state_db)
    con.execute("DELETE FROM decisions WHERE seq = ?", (row["seq"],))
    con.execute("UPDATE decisions SET principal = 'someone@else' WHERE seq = 1")
    con.commit()
    con.close()
    status = _status(p)
    assert status["ledger_integrity"] == "BROKEN"
    rc, out = _signoff(p)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "decision chain is broken" in out["models"][0]["reasons"]
    rc, out = _convert(p, "--force")
    assert rc == 1 and "decision chain is broken" in json.dumps(out)


def test_separation_of_duties_unless_policy_allows(validated: Pipeline) -> None:
    p = validated
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0
    rc, out = _signoff(p, principal=APPROVER)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "separation of duties" in out["models"][0]["reasons"]

    SIGNER.write_policy("allow_same_signer: true\n")
    rc, out = _signoff(p, principal=APPROVER)
    assert rc == 0 and out["status"] == "VERIFIED"


def test_accept_unapproved_is_gone_and_unapproved_conversions_cannot_be_signed_off(
    validated: Pipeline,
) -> None:
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(
            ["convert", "--proposal", "p.yml", "--target-dialect", "duckdb", "--accept-unapproved"]
        )
    assert exc.value.code == 2

    p = validated
    con = sqlite3.connect(p.state_db)
    con.execute("UPDATE conversions SET approval_sha256 = NULL")
    con.commit()
    con.close()
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0
    rc, out = _signoff(p)
    assert rc == 1 and out["status"] == "REFUSED"
    assert "was not made from a signed approval" in out["models"][0]["reasons"]

    with StateLedger(p.state_db) as ledger:
        from signing_helpers import record_signed_approval

        other = record_signed_approval(ledger, ["OTHER/m_other"])
    con = sqlite3.connect(p.state_db)
    con.execute("UPDATE conversions SET approval_sha256 = ?", (other,))
    con.commit()
    con.close()
    rc, out = _signoff(p)
    assert rc == 1 and "does not cover" in out["models"][0]["reasons"]


def test_validate_on_another_dbt_dir_does_not_count(
    tmp_path: Path, employees_numeric_key_xml_path: Path
) -> None:
    p = _approved_pipeline(tmp_path, employees_numeric_key_xml_path)
    clean_copy = tmp_path / "clean_copy"
    shutil.copytree(p.dbt_dir, clean_copy)
    mart = _mart_sql(p)
    mart.write_text(mart.read_text(encoding="utf-8") + "\n-- TODO(inf2dbt): placeholder\n")
    rc, out = _validate(p, dbt_compile=False)
    assert rc == 1
    assert "INF-VAL-007" in {d["code"] for d in out["diagnostics"]}
    rc, out = _validate(p, dbt_dir=clean_copy)
    assert rc == 0, out
    assert out["dbt_compile_status"] == "PASS", out
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0
    rc, out = _signoff(p)
    assert rc == 1
    assert "latest validation run" in out["models"][0]["reasons"]


def test_file_change_after_signoff_invalidates_and_reconversion_needs_fresh_runs(
    validated: Pipeline,
) -> None:
    p = validated
    _reconcile_and_sign_off(p)
    mart = _mart_sql(p)
    original = mart.read_text(encoding="utf-8")

    mart.write_text(original.replace("select", "select /* edited */", 1), encoding="utf-8")
    status = _status(p)
    row = _model_status(status)
    assert row["status"] == "INVALIDATED" and "changed after sign-off" in row["reason"]
    assert all(c["status"] != "VERIFIED" for c in status.get("conversions", []))

    mart.write_text(original, encoding="utf-8")
    assert _model_status(_status(p))["status"] == "VERIFIED"

    mart.write_text(original.replace("select", "select /* edited */", 1), encoding="utf-8")
    rc, out = _validate(p, dbt_compile=False)
    assert rc == 1 and "INF-VAL-007" in {d["code"] for d in out["diagnostics"]}
    mart.write_text(original, encoding="utf-8")

    rc, _ = _convert(p, "--force")
    assert rc == 0
    assert _model_status(_status(p))["status"] == "INVALIDATED"
    rc, out = _signoff(p)
    assert rc == 1
    assert "older than conversion run" in out["models"][0]["reasons"]
    assert _validate(p)[0] == 0
    rc, out = _signoff(p)
    assert rc == 1 and "newer than conversion run" in out["models"][0]["reasons"]

    assert _reconcile(p, with_dbt_dir=False)[0] == 0
    rc, out = _signoff(p)
    assert rc == 1 and "recorded no dbt dir evidence" in out["models"][0]["reasons"]
    assert _reconcile(p)[0] == 0
    assert _reconcile(p)[0] == 0
    rc, out = _signoff(p)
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


def test_decision_chain_detects_edit_removal_and_insert(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        payloads = [
            canonical_payload({"kind": "approval", "tool": "inf2dbt", "n": n}) for n in range(3)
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
