from __future__ import annotations

import json
import stat
import subprocess
import tomllib
from pathlib import Path

import duckdb
import pytest
import yaml
from signing_helpers import approve_proposal_file

import inf2dbt.reconcile.reladiff_adapter as reladiff_adapter
from inf2dbt.cli import main
from inf2dbt.convert.egress_guard import (
    EgressBlockedError,
    check_prompt_for_leaks,
    redact_url,
    sanitize_diagnostic_text,
    validate_api_endpoint,
)
from inf2dbt.convert.llm_engine import HybridLlmEngine, LlmResponse, _make_request_guard
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.ir import MappingIR, MappingVariableIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml
from inf2dbt.reconcile.query_builder import TableReconcileSpec
from inf2dbt.reconcile.reladiff_adapter import build_reladiff_command, run_reladiff
from inf2dbt.state.ledger import StateLedger

SECRET = "SuperSecretPass99!"
SSN = "123-45-6789"
EMAIL = "alice.secret@corp.example"
SENSITIVE_VALUES = (SECRET, SSN, EMAIL)


def _assert_no_leaks(text: str | bytes, *, context: str) -> None:
    if isinstance(text, bytes):
        for needle in SENSITIVE_VALUES:
            assert needle.encode("utf-8") not in text, f"{needle!r} leaked into {context}"
    else:
        for needle in SENSITIVE_VALUES:
            assert needle not in text, f"{needle!r} leaked into {context}"


def _mapping_with_secrets() -> MappingIR:
    return MappingIR(
        source_file="secret_map.xml",
        source_sha256="a" * 64,
        folder_name="SEC",
        mapping_name="m_secret_customer",
        variables=[
            MappingVariableIR(
                name="$$API_SECRET",
                datatype="string",
                is_param=True,
                default_value=SECRET,
            ),
            MappingVariableIR(
                name="$$CONTACT",
                datatype="string",
                is_param=True,
                default_value=EMAIL,
            ),
        ],
        resolved_params={
            "$$DB_PASSWORD": SECRET,
            "$$FALLBACK_EMAIL": EMAIL,
            "$$TEST_SSN": SSN,
        },
        nodes=[
            NodeIR(
                instance_name="exp_mask",
                transformation_name="exp_mask",
                node_type="Expression",
                attributes={
                    "Filter Condition": (
                        f"email = '{EMAIL}' AND ssn = '{SSN}' AND password = '{SECRET}'"
                    ),
                    "Connection Information": f"postgresql://svc:{SECRET}@db.corp.internal:5432/dw",
                    "DB Password": SECRET,
                },
                ports=[
                    PortIR(name="cust_id", datatype="integer", port_type="INPUT/OUTPUT"),
                    PortIR(
                        name="unconnected_ssn_port",
                        datatype="string",
                        port_type="INPUT/OUTPUT",
                        default_value=f"'{SSN}'",
                    ),
                    PortIR(
                        name="unconnected_email_port",
                        datatype="string",
                        port_type="INPUT/OUTPUT",
                        default_value=f"'{EMAIL}'",
                    ),
                ],
            ),
            NodeIR(
                instance_name="tgt_cust",
                transformation_name="tgt_cust",
                node_type="Target Definition",
                ports=[
                    PortIR(name="cust_id", datatype="integer", port_type="INPUT"),
                ],
            ),
        ],
    )


@pytest.mark.parametrize(
    "bad_url",
    [
        f"https://svc:{SECRET}@llm-gateway.example.internal/v1",
        f"https://:{SECRET}@llm-gateway.example.internal/v1",
        f"https://{SECRET}@llm-gateway.example.internal/v1",
        f"http://llm-gateway.example.internal/v1?api_key={SECRET}",
        f"https://evil.example.net/v1?token={SECRET}#secret={SECRET}",
        f"https://svc:{SECRET}@evil.example.net/v1;api_key={SECRET}",
        f"ftp://svc:{SECRET}@llm-gateway.example.internal/v1",
        f"not-a-url:{SECRET}@host/v1",
        f"https://svc:{SECRET}@[invalid/v1",
    ],
)
def test_endpoint_url_redaction_never_leaks_credentials(
    bad_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    assert SECRET not in redact_url(bad_url)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_api_endpoint(bad_url, allowed_api_hosts=["llm-gateway.example.internal"])
    assert exc_info.value.diagnostic.code == "INF-SEC-001"
    _assert_no_leaks(str(exc_info.value), context="EgressBlockedError")
    _assert_no_leaks(exc_info.value.diagnostic.message, context="INF-SEC-001 diagnostic")


def test_request_guard_redacts_redirect_and_base_urls() -> None:
    class _Req:
        def __init__(self, url: str) -> None:
            self.url = url

    guard = _make_request_guard(
        f"https://llm-gateway.example.internal/v1?api_key={SECRET}",
        allowed_api_hosts=["llm-gateway.example.internal", "other.example.internal"],
        allow_external_egress=False,
    )
    with pytest.raises(EgressBlockedError) as exc_info:
        guard(_Req(f"https://other.example.internal/v1?token={SECRET}"))
    assert exc_info.value.diagnostic.code == "INF-SEC-001"
    _assert_no_leaks(str(exc_info.value), context="request_guard exception")
    _assert_no_leaks(exc_info.value.diagnostic.message, context="request_guard diagnostic")


def test_cli_convert_rejected_endpoint_never_leaks_secret_to_outputs_or_ledger(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    mapping = _mapping_with_secrets()
    mapping.nodes[0].ports.append(
        PortIR(
            name="v_prev",
            datatype="string",
            port_type="LOCAL VARIABLE",
            expression="v_prev || 'x'",
        )
    )
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, [mapping], [])
    prop = plan_corpus_hierarchies([mapping], [], ir_dir=ir_dir)[0]
    approve_proposal_file(write_proposal_yaml(prop, prop_dir), ir_dir=ir_dir)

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
            f"https://svc:{SECRET}@evil.example.net/v1?token={SECRET}",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 1
    _assert_no_leaks(captured.out, context="CLI stdout")
    _assert_no_leaks(captured.err, context="CLI stderr")
    if state_db.exists():
        _assert_no_leaks(state_db.read_bytes(), context="state.db")


def test_inf_sec_002_reports_kinds_and_counts_only_never_values(tmp_path: Path) -> None:
    payload = (
        f"SELECT * FROM t WHERE ssn = '{SSN}' "
        f"AND email = '{EMAIL}' AND password = '{SECRET}'"
    )
    diags = check_prompt_for_leaks(payload, enforce_redaction=True, source_artifact="m_sec")
    assert len(diags) == 1
    diag = diags[0]
    assert diag.code == "INF-SEC-002"
    assert "ssn=1" in diag.message
    assert "email=1" in diag.message
    assert "credential=1" in diag.message
    _assert_no_leaks(diag.message, context="INF-SEC-002 message")

    db_path = tmp_path / "state.db"
    with StateLedger(db_path) as ledger:
        run_id = ledger.start_run("convert")
        ledger.record_diagnostics(run_id, diags)
        ledger.finish_run(run_id, status="FAILED")
    _assert_no_leaks(db_path.read_bytes(), context="state.db after INF-SEC-002")


def test_hybrid_engine_blocks_unredacted_leak_without_echoing_values() -> None:
    mapping = _mapping_with_secrets()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    called = 0

    def _never_called(messages: list[dict[str, str]], model: str) -> LlmResponse:
        nonlocal called
        called += 1
        return LlmResponse(content="{}")

    engine = HybridLlmEngine(
        llm_config=LlmGatewayConfig(base_url="https://127.0.0.1:4000/v1", redact_literals=True),
        llm_caller=_never_called,
        custom_guidelines=f"Contact {EMAIL}, SSN {SSN}, password={SECRET}",
    )
    res = engine.convert(mapping, prop, "duckdb", ProjectConfig(target_dialect="duckdb"))
    assert called == 0
    assert res.status == "FAILED"
    sec_diags = [d for d in res.diagnostics if d.code == "INF-SEC-002"]
    assert sec_diags
    for d in res.diagnostics:
        _assert_no_leaks(d.message, context="hybrid engine diagnostic")


def test_reladiff_passes_credentials_via_0600_toml_never_argv_and_scrubs_stderr() -> None:
    src_uri = f"postgresql://svc:{SECRET}@legacy.corp.internal:5432/prod?sslmode=require"
    tgt_uri = f"postgresql://svc:{SECRET}@target.corp.internal:5432/dw?token={SECRET}"
    spec = TableReconcileSpec(
        model_name="dim_customers",
        source_table="legacy.dim_customers",
        target_table="dbt.dim_customers",
        join_columns=["cust_id"],
        source_connection=src_uri,
        target_connection=tgt_uri,
        source_filter=f"email <> '{EMAIL}'",
        target_filter=f"email <> '{EMAIL}'",
        sample_limit=10,
    )

    static_cmd = build_reladiff_command(spec, compare_columns=["email", "ssn"])
    _assert_no_leaks(" ".join(static_cmd), context="build_reladiff_command argv")
    assert "postgresql://" not in " ".join(static_cmd)

    observed: dict[str, object] = {}

    def _inspect_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        observed["argv"] = list(cmd)
        conf_idx = cmd.index("--conf") + 1
        conf_path = Path(cmd[conf_idx])
        observed["conf_path"] = conf_path
        observed["mode"] = stat.S_IMODE(conf_path.stat().st_mode)
        observed["parsed_toml"] = tomllib.loads(conf_path.read_text(encoding="utf-8"))
        return subprocess.CompletedProcess(
            cmd,
            1,
            stdout=f"- 1, {SSN}, {EMAIL}\n+ 1, 999-99-9999, bob@corp.example\n",
            stderr=(
                f"ERROR connecting to {src_uri} (password={SECRET}) "
                f"oracle svc/{SECRET}@ora.corp.internal:1521/orcl "
                f"for {EMAIL} ssn={SSN}\n"
                f"- 1, {SSN}, {EMAIL}\n"
            ),
        )

    res = run_reladiff(spec, reladiff_executable="reladiff", runner=_inspect_runner)

    argv_joined = " ".join(observed["argv"])
    _assert_no_leaks(argv_joined, context="reladiff subprocess argv")
    assert "postgresql://" not in argv_joined
    assert observed["mode"] == 0o600
    parsed = observed["parsed_toml"]
    assert isinstance(parsed, dict)
    assert parsed["run"]["reconcile"]["1"]["database"] == src_uri
    assert parsed["run"]["reconcile"]["2"]["database"] == tgt_uri
    assert parsed["run"]["reconcile"]["where"] == f"email <> '{EMAIL}'"
    assert not observed["conf_path"].exists()

    assert res.matched is False
    assert res.mismatch_count == 2
    assert len(res.sample_lines) == 2
    for ln in res.sample_lines:
        _assert_no_leaks(ln, context="masked reladiff sample_lines")
        assert ln.startswith(("- h:", "+ h:"))
    for diag in res.diagnostics:
        _assert_no_leaks(diag.message, context="reladiff INF-REC-003 diagnostic")
    _assert_no_leaks(" ".join(res.command), context="ReladiffResult.command")


def test_reladiff_cleans_temp_file_and_scrubs_runner_exception() -> None:
    spec = TableReconcileSpec(
        model_name="dim_customers",
        source_table="legacy.cust",
        target_table="dbt.cust",
        join_columns=["id"],
        source_connection=f"postgresql://svc:{SECRET}@legacy.db:5432/prod",
        target_connection=f"postgresql://svc:{SECRET}@target.db:5432/dw",
    )
    seen_path: list[Path] = []

    def _boom(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        seen_path.append(Path(cmd[cmd.index("--conf") + 1]))
        raise RuntimeError(
            f"failed to connect to postgresql://svc:{SECRET}@legacy.db:5432/prod for {EMAIL}"
        )

    res = run_reladiff(spec, reladiff_executable="reladiff", runner=_boom)
    assert seen_path and not seen_path[0].exists()
    assert res.matched is False
    assert res.diagnostics
    _assert_no_leaks(res.diagnostics[0].message, context="reladiff exception diagnostic")


def test_sanitize_diagnostic_text_scrubs_urls_dsns_kv_and_pii() -> None:
    raw = (
        f"conn=postgresql://svc:{SECRET}@db.corp.internal:5432/prod?token={SECRET} "
        f"jdbc:oracle:thin:svc/{SECRET}@ora.corp.internal:1521:orcl "
        f"password='{SECRET}' email={EMAIL} ssn={SSN}"
    )
    cleaned = sanitize_diagnostic_text(raw)
    _assert_no_leaks(cleaned, context="sanitize_diagnostic_text")
    assert "db.corp.internal" in cleaned


def test_cli_reconcile_masks_pii_samples_by_default_and_honors_show_sample_values(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "recon.duckdb"
    con = duckdb.connect(str(db_file))
    con.execute("CREATE SCHEMA legacy; CREATE SCHEMA dbt_target;")
    con.execute("CREATE TABLE legacy.customers (ssn VARCHAR, email VARCHAR, note VARCHAR)")
    con.execute("CREATE TABLE dbt_target.customers (ssn VARCHAR, email VARCHAR, note VARCHAR)")
    con.execute(
        "INSERT INTO legacy.customers VALUES (?, ?, ?)",
        [SSN, EMAIL, SECRET],
    )
    con.execute(
        "INSERT INTO dbt_target.customers VALUES (?, ?, ?)",
        [SSN, "changed@corp.example", "other"],
    )
    con.close()

    cfg_path = tmp_path / "reconcile.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(db_file),
                "tables": [
                    {
                        "model_name": "dim_customers",
                        "source_table": "legacy.customers",
                        "target_table": "dbt_target.customers",
                        "join_columns": ["ssn"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    state_masked = tmp_path / "state_masked.db"
    rc_masked = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--state-db",
            str(state_masked),
            "--format",
            "json",
        ]
    )
    out_masked = capsys.readouterr()
    assert rc_masked == 1
    _assert_no_leaks(out_masked.out, context="reconcile stdout (default masked)")
    _assert_no_leaks(out_masked.err, context="reconcile stderr (default masked)")
    _assert_no_leaks(state_masked.read_bytes(), context="state.db (default masked)")

    parsed_masked = json.loads(out_masked.out)
    assert parsed_masked["samples_masked"] is True
    assert parsed_masked["sample_diffs"]
    data_block = next(b for b in parsed_masked["sample_diffs"] if b["tier"] == "data")
    sample0 = data_block["samples"][0]
    assert sample0["_diff_status"] == "VALUE_MISMATCH"
    assert str(sample0["ssn"]).startswith("h:")
    assert str(sample0["column_diffs"]["email"]["source"]).startswith("h:")

    state_raw = tmp_path / "state_raw.db"
    rc_raw = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--show-sample-values",
            "--state-db",
            str(state_raw),
            "--format",
            "json",
        ]
    )
    out_raw = capsys.readouterr()
    assert rc_raw == 1
    parsed_raw = json.loads(out_raw.out)
    assert parsed_raw["samples_masked"] is False
    assert SSN in out_raw.out
    assert EMAIL in out_raw.out
    assert EMAIL.encode("utf-8") in state_raw.read_bytes()


def test_cli_reconcile_reladiff_masks_samples_and_scrubs_credentials_end_to_end(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_argv: list[list[str]] = []

    def _fake_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        captured_argv.append(list(cmd))
        return subprocess.CompletedProcess(
            cmd,
            1,
            stdout=f"- 1, {SSN}, {EMAIL}\n+ 1, 000-00-0000, diff@corp.example\n",
            stderr=f"WARN auth postgresql://svc:{SECRET}@db.corp.internal:5432/prod for {EMAIL}\n",
        )

    monkeypatch.setattr(reladiff_adapter.shutil, "which", lambda _name: "/usr/bin/reladiff")
    monkeypatch.setattr(reladiff_adapter, "_default_runner", _fake_runner)

    cfg_path = tmp_path / "reconcile_reladiff.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "engine": "reladiff",
                "tier": "data",
                "tables": [
                    {
                        "model_name": "dim_customers",
                        "source_table": "legacy.customers",
                        "target_table": "dbt.customers",
                        "join_columns": ["id"],
                        "source_connection": f"postgresql://svc:{SECRET}@legacy.db:5432/prod",
                        "target_connection": f"postgresql://svc:{SECRET}@target.db:5432/dw",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    state_db = tmp_path / "reladiff_state.db"
    rc = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = capsys.readouterr()
    assert rc == 1
    assert captured_argv
    _assert_no_leaks(" ".join(captured_argv[0]), context="CLI reladiff subprocess argv")
    _assert_no_leaks(out.out, context="CLI reladiff stdout")
    _assert_no_leaks(out.err, context="CLI reladiff stderr")
    _assert_no_leaks(state_db.read_bytes(), context="CLI reladiff state.db")


@pytest.mark.parametrize("extra_flags", [[], ["--redact-literals"]])
def test_cli_inspect_no_prune_honors_redact_literals(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    extra_flags: list[str],
) -> None:
    ir_dir = tmp_path / "ir"
    mapping = _mapping_with_secrets()
    write_ir_directory(ir_dir, [mapping], [])

    rc = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            mapping.mapping_name,
            "--no-prune",
            *extra_flags,
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    _assert_no_leaks(captured.out, context="inspect --no-prune stdout")
    _assert_no_leaks(captured.err, context="inspect --no-prune stderr")

    data = json.loads(captured.out)
    assert data["pruned"] is False
    assert data["redacted_literals_count"] >= 3
    exp_node = next(n for n in data["ir"]["nodes"] if n["instance"] == "exp_mask")
    port_names = {p["name"] for p in exp_node["ports"]}
    assert "unconnected_ssn_port" in port_names
    assert "unconnected_email_port" in port_names

    rc_raw = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            mapping.mapping_name,
            "--no-prune",
            "--no-redact-literals",
            "--format",
            "json",
        ]
    )
    raw_out = capsys.readouterr().out
    assert rc_raw == 0
    assert SECRET in raw_out
    assert SSN in raw_out
    assert EMAIL in raw_out


def test_cli_inspect_pruned_also_redacts_secrets_and_pii(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    mapping = _mapping_with_secrets()
    write_ir_directory(ir_dir, [mapping], [])

    rc = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            mapping.mapping_name,
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    _assert_no_leaks(captured.out, context="inspect --prune stdout")
    _assert_no_leaks(captured.err, context="inspect --prune stderr")
