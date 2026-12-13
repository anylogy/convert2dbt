from __future__ import annotations

import importlib.metadata
import json
import sqlite3
import stat
import subprocess
from pathlib import Path

import pytest
import toon_format
import yaml
from dbt_stand_in import passing_dbt
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from signing_helpers import approve_proposal_file, cli_approve
from test_fix_loop_scope import _convert_args, _make_project

from odi2dbt.cli import main
from odi2dbt.state.ledger import (
    StateLedger,
    clear_provenance_caches,
    detect_dbt_version,
    prompt_pack_metadata,
)


def test_ledger_schema_and_legacy_db_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_state.db"
    con = sqlite3.connect(str(db_path))
    con.executescript(
        """
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            started_at TEXT NOT NULL,
            target_dialect TEXT,
            args_json TEXT
        );
        CREATE TABLE proposals (
            run_id TEXT NOT NULL,
            proposal_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            proposal_path TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (run_id, proposal_id)
        );
        CREATE TABLE conversions (
            run_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            attempt INTEGER NOT NULL,
            engine_name TEXT NOT NULL,
            status TEXT NOT NULL,
            files_json TEXT,
            prompt_tokens INTEGER DEFAULT 0,
            completion_tokens INTEGER DEFAULT 0,
            PRIMARY KEY (run_id, artifact_id, attempt)
        );
        INSERT INTO runs (run_id, command, started_at, target_dialect, args_json)
        VALUES ('run_legacy', 'propose', '2026-01-01T00:00:00+00:00', 'oracle', '{}');
        INSERT INTO proposals (
            run_id, proposal_id, artifact_id, proposal_path, status, created_at
        ) VALUES (
            'run_legacy', 'prop_old', 'DEMO/MAP_OLD', '/tmp/prop_old.yml',
            'PROPOSED', '2026-01-01T00:00:00+00:00'
        );
        """
    )
    con.commit()
    con.close()

    with StateLedger(db_path) as ledger:
        run_cols = {
            r["name"] for r in ledger._conn.execute("PRAGMA table_info(runs)").fetchall()
        }
        prop_cols = {
            r["name"] for r in ledger._conn.execute("PRAGMA table_info(proposals)").fetchall()
        }
        conv_cols = {
            r["name"] for r in ledger._conn.execute("PRAGMA table_info(conversions)").fetchall()
        }
        assert {
            "dbt_version",
            "prompt_version",
            "prompt_hash",
            "model_name",
            "input_tokens",
            "output_tokens",
            "latency_ms",
            "finished_at",
            "status",
        }.issubset(run_cols)
        assert {
            "approved_by",
            "approved_at",
            "approval_note",
            "approval_run_id",
            "updated_at",
        }.issubset(prop_cols)
        assert {
            "latency_ms",
            "model_name",
            "prompt_version",
            "prompt_hash",
            "created_at",
        }.issubset(conv_cols)

        app_run = ledger.start_run("approve", dbt_version="1.12.8")
        updated = ledger.record_proposal_approval(
            "prop_old",
            status="APPROVED",
            approved_by="alice",
            approval_note="Reviewed legacy ODI plan",
            approval_run_id=app_run,
            require_approver=True,
        )
        ledger.finish_run(app_run, latency_ms=23)

        assert updated["status"] == "APPROVED"
        assert updated["approved_by"] == "alice"
        assert updated["approval_note"] == "Reviewed legacy ODI plan"
        assert updated["approval_run_id"] == app_run
        assert len(ledger.list_proposals()) == 1
        assert len(ledger.list_proposals(run_id=app_run)) == 1
        summary = ledger.get_status_summary()
        assert summary["proposals_count"] == 1
        assert summary["proposals"][0]["approved_by"] == "alice"
        assert summary["recent_runs"][0]["latency_ms"] == 23


def test_prompt_pack_metadata_and_hash_sensitivity(tmp_path: Path) -> None:
    clear_provenance_caches()
    ver, digest = prompt_pack_metadata()
    assert ver == "1.1"
    assert digest is not None and len(digest) == 64

    p1 = tmp_path / "convert_hybrid.yml"
    p2 = tmp_path / "fix_dbt_errors.yml"
    p1.write_text('version: "1.1"\nsystem_message: "convert"\n', encoding="utf-8")
    p2.write_text('version: "1.1"\nsystem_message: "fix"\n', encoding="utf-8")

    v_a, h_a = prompt_pack_metadata(prompts_dir=tmp_path)
    assert v_a == "1.1"
    assert h_a is not None and len(h_a) == 64

    p2.write_text('version: "1.2"\nsystem_message: "fix v2"\n', encoding="utf-8")
    v_b, h_b = prompt_pack_metadata(prompts_dir=tmp_path)
    assert h_b != h_a
    assert v_b == "convert_hybrid=1.1,fix_dbt_errors=1.2"

    v_sub, h_sub = prompt_pack_metadata(["convert_hybrid.yml"], prompts_dir=tmp_path)
    assert v_sub == "1.1"
    assert h_sub != h_b


def test_detect_dbt_version_venv_metadata_and_subprocess_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_provenance_caches()
    fake_venv = tmp_path / "dbt_venv"
    fake_bin = fake_venv / "bin" / "dbt"
    fake_meta = fake_venv / "lib" / "python3.12" / "site-packages" / "dbt_core-1.11.4.dist-info"
    fake_bin.parent.mkdir(parents=True)
    fake_meta.mkdir(parents=True)
    fake_bin.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    fake_bin.chmod(fake_bin.stat().st_mode | stat.S_IXUSR)
    (fake_meta / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: dbt-core\nVersion: 1.11.4\n\nSummary: dbt\n",
        encoding="utf-8",
    )

    def _forbid_subproc(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("detect_dbt_version should not spawn subprocess for venv dist-info")

    monkeypatch.setattr(subprocess, "run", _forbid_subproc)
    assert detect_dbt_version(str(fake_bin), allow_subprocess=False) == "1.11.4"
    assert detect_dbt_version(str(fake_bin), allow_subprocess=True) == "1.11.4"

    clear_provenance_caches()
    script = tmp_path / "standalone_dbt.sh"
    script.write_text(
        "#!/bin/sh\necho 'Core:'\necho '  - installed: 1.9.7'\n",
        encoding="utf-8",
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setattr(
        importlib.metadata,
        "version",
        lambda _name: (_ for _ in ()).throw(importlib.metadata.PackageNotFoundError("dbt-core")),
    )
    assert detect_dbt_version(str(script), allow_subprocess=False) is None

    monkeypatch.undo()
    clear_provenance_caches()
    assert detect_dbt_version(str(script), allow_subprocess=True) == "1.9.7"


def test_cli_full_pipeline_records_provenance_approval_and_status(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    expected_pver, expected_phash = prompt_pack_metadata()
    expected_dbt = detect_dbt_version()

    xml = odi_fixtures_dir / "odi_pkg_single_mapping.xml"
    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert main(["assess", "--ir-dir", str(ir_dir), "--state-db", str(state_db)]) == 0
    capsys.readouterr()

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

    prop_yml = next(prop_dir.glob("*.yml"))

    assert (
        main(
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 1
    )
    refused_out = json.loads(capsys.readouterr().out)
    assert refused_out["approved"] is False

    rc_app = cli_approve(main,
        [
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--note",
            "Wave 1 ODI signoff",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="alice.reviewer")
    assert rc_app == 0
    app_out = json.loads(capsys.readouterr().out)
    assert app_out["approved"] is True
    assert app_out["status"] == "APPROVED"
    assert app_out["approved_by"] == "alice.reviewer"
    app_run_id = app_out["run_id"]

    updated_raw = yaml.safe_load(prop_yml.read_text(encoding="utf-8"))
    assert updated_raw["status"] == "APPROVED"
    assert updated_raw["approved_by"] == "alice.reviewer"
    assert updated_raw["approved_at"]
    assert updated_raw["approval_note"] == "Wave 1 ODI signoff"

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

    raw = yaml.safe_load(prop_yml.read_text(encoding="utf-8"))
    for model in raw["models"]:
        model["review_blockers"] = []
        if model.get("materialization") == "unresolved":
            model["materialization"] = "table"
    prop_yml.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--note",
                "Wave 1 ODI signoff",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="alice.reviewer")
        == 0
    )
    app_run_id = json.loads(capsys.readouterr().out)["run_id"]

    assert (
        main(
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
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--offline-stubs",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    with StateLedger(state_db) as ledger:
        runs = ledger.list_runs()
        assert len(runs) == 8
        for r in runs:
            assert r["dbt_version"] == expected_dbt
            assert r["prompt_version"] == expected_pver
            assert r["prompt_hash"] == expected_phash
            assert r["latency_ms"] >= 0
            assert r["finished_at"] is not None
            assert r["status"] == "COMPLETED"
        props = ledger.latest_proposals()
        assert len(props) == 1
        assert props[0]["status"] == "APPROVED"
        assert props[0]["approved_by"] == "alice.reviewer"
        assert props[0]["approved_at"] is not None
        assert props[0]["approval_run_id"] == app_run_id
        convs = ledger.list_conversions()
        assert len(convs) == 1
        assert convs[0]["latency_ms"] >= 0
        assert convs[0]["prompt_version"] == expected_pver
        assert convs[0]["prompt_hash"] == expected_phash

    assert main(["status", "--state-db", str(state_db), "--format", "json"]) == 0
    st_json = json.loads(capsys.readouterr().out)
    assert st_json["runs_total"] == 8
    assert st_json["proposals_count"] == 1
    assert st_json["recent_runs"][0]["dbt_version"] == (expected_dbt or "-")
    assert st_json["recent_runs"][0]["prompt_version"] == expected_pver
    assert st_json["recent_runs"][0]["prompt_hash"] == expected_phash
    assert st_json["proposals"][0]["status"] == "APPROVED"
    assert st_json["proposals"][0]["approved_by"] == "alice.reviewer"
    assert st_json["conversions"][0]["prompt_hash"] == expected_phash

    assert main(["status", "--state-db", str(state_db), "--format", "toon"]) == 0
    st_toon = toon_format.decode(capsys.readouterr().out)
    assert st_toon["proposals"][0]["approved_by"] == "alice.reviewer"
    assert st_toon["recent_runs"][0]["prompt_version"] == expected_pver

    assert main(["status", "--state-db", str(state_db), "--format", "md"]) == 0
    st_md = capsys.readouterr().out
    assert "alice.reviewer" in st_md
    assert expected_phash in st_md
    assert "### proposals" in st_md

    assert (
        main(["status", "--run-id", app_run_id, "--state-db", str(state_db), "--format", "json"])
        == 0
    )
    st_filtered = json.loads(capsys.readouterr().out)
    assert len(st_filtered["recent_runs"]) == 1
    assert st_filtered["recent_runs"][0]["command"] == "approve"
    assert st_filtered["proposals"][0]["approved_by"] == "alice.reviewer"


def test_cli_hybrid_fix_loop_records_model_tokens_latency_and_prompt_hash(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=True)
    for pf in sorted(paths["prop"].glob("*.yml")):
        approve_proposal_file(pf, ir_dir=paths["ir"], principal="bob.architect")
    capsys.readouterr()

    dbt_calls = passing_dbt(monkeypatch)
    gateway = replay_gateway(monkeypatch, "join_mapping_fix_loop")
    rc = main(
        _convert_args(
            paths,
            "--mode",
            "hybrid",
            "--max-fix-attempts",
            "2",
            "--llm-base-url",
            GATEWAY_URL,
            "--llm-model",
            "qwen3-coder-32b",
            "--allowed-api-hosts",
            GATEWAY_HOST,
            "--format",
            "json",
        )
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert len(gateway.requests) == 2
    assert [c for c, _ in dbt_calls] == ["compile"]

    expected_ver, expected_hash = prompt_pack_metadata(["convert_hybrid.yml", "fix_dbt_errors.yml"])
    with StateLedger(paths["state"]) as ledger:
        run = next(r for r in ledger.list_runs() if r["run_id"] == conv_out["run_id"])
        assert run["model_name"] == "qwen3-coder-32b"
        assert run["prompt_version"] == expected_ver
        assert run["prompt_hash"] == expected_hash
        assert (run["input_tokens"], run["output_tokens"]) == (200, 80)
        assert run["latency_ms"] >= 0
        assert run["status"] == "COMPLETED"

        convs = ledger.list_conversions(run_id=run["run_id"])
        assert len(convs) == 1
        c = convs[0]
        assert c["attempt"] == 2
        assert c["model_name"] == "qwen3-coder-32b"
        assert c["prompt_version"] == expected_ver
        assert c["prompt_hash"] == expected_hash
        assert (c["prompt_tokens"], c["completion_tokens"]) == (200, 80)
        assert c["latency_ms"] >= 0

        props = ledger.latest_proposals()
        assert len(props) == 1
        assert props[0]["status"] == "APPROVED"
        assert props[0]["approved_by"] == "bob.architect"

    assert main(["status", "--state-db", str(paths["state"]), "--format", "json"]) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["recent_runs"][0]["model_name"] == "qwen3-coder-32b"
    assert st["recent_runs"][0]["input_tokens"] == 200
    assert st["recent_runs"][0]["output_tokens"] == 80
    assert st["recent_runs"][0]["prompt_hash"] == expected_hash
    assert st["conversions"][0]["model_name"] == "qwen3-coder-32b"
    assert st["conversions"][0]["input_tokens"] == 200
    assert st["conversions"][0]["output_tokens"] == 80
    assert st["proposals"][0]["approved_by"] == "bob.architect"


def test_ledger_approval_guards_and_context_exit_finalizes_run(tmp_path: Path) -> None:
    db = tmp_path / "s.db"
    with StateLedger(db) as ledger:
        rid = ledger.start_run("propose")
        ledger.record_proposal(
            rid,
            proposal_id="p_1",
            artifact_id="DEMO/M1",
            proposal_path="/tmp/p_1.yml",
            status="PROPOSED",
        )
        with pytest.raises(ValueError, match="Unsupported proposal approval status"):
            ledger.record_proposal_approval("p_1", status="PROPOSED")
        with pytest.raises(ValueError, match="approved_by"):
            ledger.record_proposal_approval(
                "p_1", status="APPROVED", approved_by=" ", require_approver=True
            )
        updated = ledger.record_proposal_approval(
            "p_1", status="MODIFIED", approved_by="carol", require_approver=True
        )
        assert updated["status"] == "MODIFIED"
        assert updated["approved_by"] == "carol"

    with StateLedger(db) as ledger:
        run = ledger.list_runs()[0]
        assert run["status"] == "COMPLETED"
        assert run["finished_at"] is not None
        assert run["latency_ms"] >= 0
