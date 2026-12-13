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
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from signing_helpers import approve_proposal_file, cli_approve

import inf2dbt.cli as infa_cli
from inf2dbt.cli import main
from inf2dbt.convert.llm_engine import HybridLlmEngine, LlmResponse
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.diagnostics import ConversionDiagnostic, ConversionResult, EmittedFile
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml
from inf2dbt.state.ledger import (
    StateLedger,
    clear_provenance_caches,
    detect_dbt_version,
    prompt_pack_metadata,
)
from inf2dbt.validate.dbt_validator import DbtValidationResult


def _stateful_mapping() -> MappingIR:
    return MappingIR(
        source_file="stateful.xml",
        source_sha256="f" * 64,
        folder_name="FIN",
        mapping_name="m_fin_delta",
        nodes=[
            NodeIR(
                instance_name="exp_delta",
                transformation_name="exp_delta",
                node_type="Expression",
                attributes={"Filter Condition": "host_ip = '10.99.88.77'"},
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(
                        name="v_diff",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount - v_prev",
                    ),
                    PortIR(
                        name="v_prev",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount",
                    ),
                ],
            ),
            NodeIR(
                instance_name="fct_delta",
                transformation_name="fct_delta",
                node_type="Target Definition",
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(name="o_delta", datatype="decimal", port_type="INPUT"),
                    PortIR(name="source_host", datatype="string", port_type="INPUT"),
                ],
            ),
        ],
    )


def test_ledger_schema_and_legacy_db_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_state.db"
    con = sqlite3.connect(str(db_path))
    con.executescript(
        """
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            cli_args_json TEXT NOT NULL DEFAULT '{}',
            target_dialect TEXT,
            dbt_version TEXT,
            prompt_version TEXT,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            status TEXT NOT NULL DEFAULT 'RUNNING'
        );
        CREATE TABLE proposals (
            run_id TEXT NOT NULL,
            proposal_id TEXT NOT NULL,
            workflow_name TEXT NOT NULL,
            proposal_json TEXT NOT NULL,
            approval_status TEXT NOT NULL DEFAULT 'PROPOSED',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (run_id, proposal_id)
        );
        CREATE TABLE conversions (
            run_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            attempt INTEGER NOT NULL,
            engine_name TEXT NOT NULL,
            emitted_files_json TEXT NOT NULL DEFAULT '[]',
            input_tokens INTEGER NOT NULL DEFAULT 0,
            output_tokens INTEGER NOT NULL DEFAULT 0,
            latency_ms INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (run_id, artifact_id, attempt)
        );
        INSERT INTO runs (run_id, command, started_at, status)
        VALUES ('run_legacy', 'propose', '2026-01-01T00:00:00+00:00', 'COMPLETED');
        INSERT INTO proposals (
            run_id, proposal_id, workflow_name, proposal_json,
            approval_status, created_at, updated_at
        ) VALUES (
            'run_legacy', 'prop_wf_old', 'wf_old', '{"workflow_name":"wf_old"}',
            'PROPOSED', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00'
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
        }.issubset(run_cols)
        assert {
            "approved_by",
            "approved_at",
            "approval_note",
            "approval_run_id",
            "proposal_path",
        }.issubset(prop_cols)
        assert {"model_name", "prompt_version", "prompt_hash", "latency_ms"}.issubset(conv_cols)

        app_run = ledger.start_run("approve", dbt_version="1.12.8")
        updated = ledger.record_proposal_approval(
            "prop_wf_old",
            approval_status="APPROVED",
            approved_by="alice",
            approval_note="Reviewed legacy plan",
            approval_run_id=app_run,
            require_approver=True,
        )
        ledger.finish_run(app_run, latency_ms=17)

        assert updated["approval_status"] == "APPROVED"
        assert updated["approved_by"] == "alice"
        assert updated["approval_note"] == "Reviewed legacy plan"
        assert updated["approval_run_id"] == app_run
        assert len(ledger.list_proposals()) == 1
        assert len(ledger.list_proposals(run_id=app_run)) == 1
        assert ledger.list_runs()[0]["latency_ms"] == 17


def test_prompt_pack_metadata_and_hash_sensitivity(tmp_path: Path) -> None:
    clear_provenance_caches()
    ver, digest = prompt_pack_metadata()
    assert ver == "1.1"
    assert digest is not None and len(digest) == 64

    p1 = tmp_path / "pack_a.yml"
    p2 = tmp_path / "pack_b.yml"
    p1.write_text('prompt_version: "1.1"\nsystem_message: "hello"\n', encoding="utf-8")
    p2.write_text('prompt_version: "1.1"\nsystem_message: "world"\n', encoding="utf-8")

    v_a, h_a = prompt_pack_metadata(prompts_dir=tmp_path)
    assert v_a == "1.1"
    assert h_a is not None and len(h_a) == 64

    p2.write_text('prompt_version: "1.2"\nsystem_message: "world v2"\n', encoding="utf-8")
    v_b, h_b = prompt_pack_metadata(prompts_dir=tmp_path)
    assert h_b != h_a
    assert v_b == "pack_a=1.1,pack_b=1.2"

    v_sub, h_sub = prompt_pack_metadata(["pack_a.yml"], prompts_dir=tmp_path)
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
    employees_numeric_key_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    expected_pver, expected_phash = prompt_pack_metadata()
    expected_dbt = detect_dbt_version()

    assert (
        main(
            [
                "ingest",
                "--input",
                str(employees_numeric_key_xml_path),
                "--out-ir",
                str(ir_dir),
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
                "assess",
                "--ir-dir",
                str(ir_dir),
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
    capsys.readouterr()

    before = {f: f.read_text(encoding="utf-8") for f in prop_dir.glob("*.yml")}
    assert main(["approve", "--proposal", str(prop_dir), "--state-db", str(state_db)]) == 1
    assert {f: f.read_text(encoding="utf-8") for f in prop_dir.glob("*.yml")} == before
    capsys.readouterr()

    rc_app = cli_approve(
        main,
        [
            "approve",
            "--proposal",
            str(prop_dir),
            "--note",
            "Wave 1 approved",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ],
        principal="alice.reviewer",
    )
    assert rc_app == 0
    app_out = json.loads(capsys.readouterr().out)
    assert app_out["status"] == "APPROVED"
    assert app_out["approved_by"] == "alice.reviewer"
    assert len(app_out["proposals"]) == 1
    app_run_id = app_out["run_id"]

    prop_yml = next(prop_dir.glob("*.yml"))
    raw_prop = yaml.safe_load(prop_yml.read_text(encoding="utf-8"))
    assert raw_prop["approval_status"] == "APPROVED"
    assert raw_prop["approved_by"] == "alice.reviewer"
    assert raw_prop["approved_at"]
    assert raw_prop["approval_note"] == "Wave 1 approved"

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
                "--dbt-compile",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    with StateLedger(state_db) as ledger:
        runs = ledger.list_runs()
        assert len(runs) == 6
        for r in runs:
            assert r["dbt_version"] == expected_dbt
            assert r["prompt_version"] == expected_pver
            assert r["prompt_hash"] == expected_phash
            assert r["latency_ms"] >= 0
            assert r["finished_at"] is not None
            assert r["status"] == "COMPLETED"
        props = ledger.latest_proposals()
        assert len(props) == 1
        assert props[0]["approval_status"] == "APPROVED"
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
    assert st_json["runs_count"] == 6
    assert st_json["recent_runs"][0]["dbt_version"] == (expected_dbt or "-")
    assert st_json["recent_runs"][0]["prompt_version"] == expected_pver
    assert st_json["recent_runs"][0]["prompt_hash"] == expected_phash
    assert st_json["proposals"][0]["approval_status"] == "APPROVED"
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
    assert st_filtered["runs_count"] == 1
    assert st_filtered["recent_runs"][0]["command"] == "approve"
    assert st_filtered["proposals"][0]["approved_by"] == "alice.reviewer"


def test_cli_hybrid_convert_records_model_tokens_latency_and_prompt_hash(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    mapping = _stateful_mapping()
    write_ir_directory(ir_dir, [mapping], [])
    prop = plan_corpus_hierarchies([mapping], [], ir_dir=ir_dir)[0]
    prop_file = write_proposal_yaml(prop, prop_dir)
    approve_proposal_file(prop_file, principal="bob.lead")

    gateway = replay_gateway(monkeypatch, "stateful_fix_loop")
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)
    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "hybrid",
            "--llm-base-url",
            GATEWAY_URL,
            "--llm-model",
            "qwen3-coder-32b",
            "--allowed-api-hosts",
            GATEWAY_HOST,
            "--max-fix-attempts",
            "2",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert len(gateway.requests) == 2

    expected_ver, expected_hash = prompt_pack_metadata(
        ["refactor_stateful_vars.yml", "fix_dbt_errors.yml"]
    )
    with StateLedger(state_db) as ledger:
        runs = ledger.list_runs()
        assert len(runs) == 1
        r = runs[0]
        assert r["run_id"] == conv_out["run_id"]
        assert r["model_name"] == "qwen3-coder-32b"
        assert r["prompt_version"] == expected_ver
        assert r["prompt_hash"] == expected_hash
        assert (r["input_tokens"], r["output_tokens"]) == (200, 80)
        assert r["latency_ms"] >= 0

        convs = ledger.list_conversions(run_id=r["run_id"])
        assert len(convs) == 1
        c = convs[0]
        assert c["attempt"] == 2
        assert c["model_name"] == "qwen3-coder-32b"
        assert c["prompt_version"] == expected_ver
        assert c["prompt_hash"] == expected_hash
        assert (c["input_tokens"], c["output_tokens"]) == (200, 80)
        assert c["latency_ms"] >= 0

        props = ledger.latest_proposals()
        assert len(props) == 1
        assert props[0]["approval_status"] == "APPROVED"
        assert props[0]["approved_by"] == "bob.lead"

    assert main(["status", "--state-db", str(state_db), "--format", "json"]) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["recent_runs"][0]["model_name"] == "qwen3-coder-32b"
    assert st["recent_runs"][0]["input_tokens"] == 200
    assert st["recent_runs"][0]["output_tokens"] == 80
    assert st["recent_runs"][0]["prompt_hash"] == expected_hash
    assert st["conversions"][0]["model_name"] == "qwen3-coder-32b"
    assert st["proposals"][0]["approved_by"] == "bob.lead"


def test_post_emit_dbt_compile_fix_accumulates_tokens_and_dbt_version(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mapping = _stateful_mapping()
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, [mapping], [])
    prop = plan_corpus_hierarchies([mapping], [], ir_dir=ir_dir)[0]
    approve_proposal_file(write_proposal_yaml(prop, prop_dir))

    replies = [
        LlmResponse(
            content=(
                '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
                '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
                "select acct_id, 1 as o_delta, '__INF_LIT_001__' as source_host "
                'from {{ ref(\'broken_ref\') }}\\n"}], "diagnostics": []}'
            ),
            input_tokens=110,
            output_tokens=30,
        ),
        LlmResponse(
            content=(
                '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
                '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
                "select acct_id, 1 as o_delta, '__INF_LIT_001__' as source_host "
                'from {{ ref(\'fixed_ref\') }}\\n"}], "diagnostics": []}'
            ),
            input_tokens=90,
            output_tokens=25,
        ),
    ]
    call_idx = 0

    def _caller(_msgs: list[dict[str, str]], _model: str) -> LlmResponse:
        nonlocal call_idx
        resp = replies[call_idx]
        call_idx += 1
        return resp

    class _InjectedEngine(HybridLlmEngine):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(llm_caller=_caller, **kwargs)

    def _fake_compile(root: Path, **_kwargs: object) -> DbtValidationResult:
        sql = (root / "models/marts/fin/fct_delta.sql").read_text(encoding="utf-8")
        if "broken_ref" in sql:
            return DbtValidationResult(
                dbt_available=True,
                dbt_version="1.12.9",
                diagnostics=[
                    ConversionDiagnostic.from_code(
                        "INF-VAL-003",
                        source_artifact=str(root),
                        message="models/marts/fin/fct_delta.sql depends on missing 'broken_ref'",
                    )
                ],
            )
        return DbtValidationResult(dbt_available=True, dbt_version="1.12.9", diagnostics=[])

    monkeypatch.setattr(infa_cli, "HybridLlmEngine", _InjectedEngine)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: "/usr/bin/dbt")
    monkeypatch.setattr(infa_cli, "run_dbt_compile", _fake_compile)
    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "hybrid",
            "--llm-base-url",
            GATEWAY_URL,
            "--llm-model",
            "deepseek-coder-v3",
            "--allowed-api-hosts",
            GATEWAY_HOST,
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    capsys.readouterr()
    assert rc == 0

    with StateLedger(state_db) as ledger:
        run = ledger.list_runs()[0]
        assert run["dbt_version"] == "1.12.9"
        assert run["model_name"] == "deepseek-coder-v3"
        assert (run["input_tokens"], run["output_tokens"]) == (200, 55)
        conv = ledger.list_conversions(run_id=run["run_id"])[0]
        assert conv["attempt"] == 2
        assert (conv["input_tokens"], conv["output_tokens"]) == (200, 55)


def test_unapproved_convert_does_not_mark_proposal_approved_and_validation_guards(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    mapping = MappingIR(
        source_file="simple.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_simple",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT")],
            ),
        ],
    )
    write_ir_directory(ir_dir, [mapping], [])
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
    capsys.readouterr()
    convert = [
        "convert",
        "--proposal",
        str(prop_dir),
        "--ir-dir",
        str(ir_dir),
        "--target-dialect",
        "postgres",
        "--dbt-dir",
        str(dbt_dir),
        "--state-db",
        str(state_db),
    ]
    with pytest.raises(SystemExit):
        main([*convert, "--accept-unapproved"])
    assert main(convert) == 1
    capsys.readouterr()
    assert not dbt_dir.exists()

    with StateLedger(state_db) as ledger:
        props = ledger.latest_proposals()
        assert len(props) == 1
        assert props[0]["approval_status"] == "PROPOSED"
        assert props[0]["approved_by"] is None

        with pytest.raises(ValueError, match="Unsupported proposal approval status"):
            ledger.record_proposal_approval(props[0]["proposal_id"], approval_status="PROPOSED")
        with pytest.raises(ValueError, match="approved_by"):
            ledger.record_proposal_approval(
                props[0]["proposal_id"],
                approval_status="APPROVED",
                approved_by="  ",
                require_approver=True,
            )

        rid = ledger.start_run("convert", dbt_version="1.12.8")
        ledger.record_conversion(
            rid,
            ConversionResult(
                artifact_id="HR/m_simple",
                engine_name="hybrid-llm",
                status="CONVERTED",
                files=[
                    EmittedFile(
                        relative_path=Path("models/marts/hr/tgt.sql"),
                        content="select 1",
                        file_kind="sql_model",
                    )
                ],
            ),
            attempt=1,
            input_tokens=300,
            output_tokens=120,
            latency_ms=450,
            model_name="qwen3-coder",
        )
        ledger.finish_run(rid)
        run = next(r for r in ledger.list_runs() if r["run_id"] == rid)
        assert (run["input_tokens"], run["output_tokens"]) == (300, 120)
        assert run["model_name"] == "qwen3-coder"
