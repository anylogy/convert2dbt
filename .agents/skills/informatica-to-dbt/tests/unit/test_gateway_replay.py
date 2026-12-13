from __future__ import annotations

import threading
from pathlib import Path

import pytest
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from signing_helpers import approve_proposal_file

import inf2dbt.cli as infa_cli
from inf2dbt.cli import main
from inf2dbt.convert.egress_guard import EgressBlockedError
from inf2dbt.convert.llm_engine import HybridLlmEngine, LlmResponse, load_prompt_pack
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml
from inf2dbt.validate.dbt_validator import DbtValidationResult

LITERAL = "10.99.88.77"
FIXTURES_DIR = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"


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
                attributes={"Filter Condition": f"host_ip = '{LITERAL}'"},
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


def _convert(base_url: str = GATEWAY_URL):
    mapping = _stateful_mapping()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    cfg = ProjectConfig(
        target_dialect="postgres",
        schema_freeze=True,
        llm=LlmGatewayConfig(
            base_url=base_url,
            allowed_api_hosts=[GATEWAY_HOST],
            max_fix_attempts=2,
            redact_literals=True,
        ),
    )
    engine = HybridLlmEngine()
    return engine, engine.convert(mapping, prop, "postgres", cfg)


def test_fix_loop_through_the_gateway_redacts_and_restores(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, "stateful_fix_loop")
    engine, result = _convert()

    assert len(gateway.requests) == 2 and gateway.remaining == 0 and gateway.unexpected == []
    assert all(r["url"] == f"{GATEWAY_URL}/chat/completions" for r in gateway.requests)
    for i in range(2):
        assert LITERAL not in gateway.sent_text(i)
    fix_prompt = gateway.messages(1)[-1]["content"]
    assert "INF-VAL-002" in fix_prompt and "INF-VAL-001" in fix_prompt
    assert result.status == "CONVERTED"
    assert f"'{LITERAL}' as source_host" in result.files[0].content
    assert engine.last_metrics.attempts_used == 2
    assert (engine.last_metrics.input_tokens, engine.last_metrics.output_tokens) == (200, 80)


def test_valid_first_reply_sends_no_fix_request(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, "stateful_convert")
    _engine, result = _convert()

    assert len(gateway.requests) == 1 and gateway.unexpected == []
    assert result.status == "CONVERTED"


def test_host_outside_the_allowlist_sends_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, [])
    with pytest.raises(EgressBlockedError):
        _convert(base_url="https://llm.elsewhere.example.test/v1")
    assert gateway.requests == []


def _kept_after_gateway_error(result: object) -> None:
    assert result.status == "PARTIAL"
    sec = [d for d in result.diagnostics if d.code == "INF-SEC-004"]
    assert len(sec) == 1
    assert GATEWAY_HOST not in sec[0].message
    assert result.files


def test_redirect_to_another_host_is_not_followed(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, "redirect_to_other_host")
    _engine, result = _convert()

    assert [r["url"] for r in gateway.requests] == [f"{GATEWAY_URL}/chat/completions"]
    _kept_after_gateway_error(result)
    assert "APIStatusError" in next(
        d.message for d in result.diagnostics if d.code == "INF-SEC-004"
    )


def test_server_error_keeps_the_draft_without_a_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, "server_error")
    _engine, result = _convert()

    assert len(gateway.requests) == 1
    _kept_after_gateway_error(result)
    assert any("models/marts" in f.relative_path.as_posix() for f in result.files)


def test_failed_fix_attempt_keeps_the_last_accepted_files(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = replay_gateway(monkeypatch, "stateful_fix_fails")
    engine, result = _convert()

    assert len(gateway.requests) == 2 and gateway.remaining == 0 and gateway.unexpected == []
    _kept_after_gateway_error(result)
    assert "IIF(acct_id > 0, 1, 0)" in result.files[0].content
    assert any(d.code == "INF-VAL-002" for d in result.diagnostics)
    assert engine.last_metrics.attempts_used == 2


def test_cli_run_continues_after_a_gateway_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    xml = FIXTURES_DIR / "hhs_ehrp2biis_update.xml"
    st = ["--state-db", str(tmp_path / "s.db"), "--format", "json"]
    assert main(["ingest", "--input", str(xml), "--out-ir", str(tmp_path / "ir"), *st]) == 0
    propose = [
        "propose",
        "--ir-dir",
        str(tmp_path / "ir"),
        "--out-proposal",
        str(tmp_path / "prop"),
    ]
    assert main([*propose, *st]) == 0
    for p in (tmp_path / "prop").glob("*.yml"):
        approve_proposal_file(p)
    capsys.readouterr()
    gateway = replay_gateway(monkeypatch, "server_error")
    rc = main(
        [
            "convert", "--proposal", str(tmp_path / "prop"), "--ir-dir", str(tmp_path / "ir"),
            "--target-dialect", "postgres",
            "--dbt-dir", str(tmp_path / "dbt"), "--mode", "hybrid",
            "--llm-base-url", GATEWAY_URL, "--allowed-api-hosts", GATEWAY_HOST, *st,
        ]
    )  # fmt: skip
    captured = capsys.readouterr()

    assert len(gateway.requests) == 1
    assert "error:" not in captured.err
    assert '"INF-SEC-004"' in captured.out
    assert list((tmp_path / "dbt").rglob("*.sql"))
    assert rc == 1


def test_infa_hybrid_prompts_forbid_todo_markers_and_unsized_varchar() -> None:
    for fname in ("convert_hybrid.yml", "fix_dbt_errors.yml", "refactor_stateful_vars.yml"):
        pack = load_prompt_pack(fname)
        assert "v2" not in str(pack.get("name", ""))
        sys_msg = str(pack.get("system_message", ""))
        assert "INF-VAL-004" in sys_msg
        assert "Never" in sys_msg and "TODO(inf2dbt)" in sys_msg
    fix_pack = load_prompt_pack("fix_dbt_errors.yml")
    few_shots_text = "\n".join(str(fs.get("content", "")) for fs in fix_pack.get("few_shots", []))
    assert "cast(null as varchar)" not in few_shots_text.lower()
    assert "varchar(255)" in few_shots_text.lower()


def test_fix_loop_stops_immediately_on_non_fixable_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gateway = replay_gateway(monkeypatch, "stateful_convert")
    mapping = _stateful_mapping()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    cfg = ProjectConfig(
        target_dialect="postgres",
        schema_freeze=True,
        llm=LlmGatewayConfig(
            base_url=GATEWAY_URL,
            allowed_api_hosts=[GATEWAY_HOST],
            max_fix_attempts=2,
            redact_literals=True,
        ),
    )

    def _non_fixable_dbt_check(_files: list[object]) -> list[ConversionDiagnostic]:
        return [
            ConversionDiagnostic.from_code(
                "INF-VAL-006",
                source_artifact=mapping.artifact_id,
                message="NOT_RUN: dbt binary missing",
            )
        ]

    engine = HybridLlmEngine(dbt_validator=_non_fixable_dbt_check)
    result = engine.convert(mapping, prop, "postgres", cfg)
    assert len(gateway.requests) == 1
    assert engine.last_metrics.attempts_used == 1
    assert result.status == "PARTIAL"


def test_fix_loop_retries_on_dbt_compile_error_and_converges() -> None:
    mapping = _stateful_mapping()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    cfg = ProjectConfig(
        target_dialect="postgres",
        schema_freeze=True,
        llm=LlmGatewayConfig(
            base_url=GATEWAY_URL,
            allowed_api_hosts=[GATEWAY_HOST],
            max_fix_attempts=2,
            redact_literals=True,
        ),
    )
    replies = [
        (
            '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
            '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
            "select acct_id, amount as o_delta, '__INF_LIT_001__' as source_host "
            'from {{ ref(\'missing_stg\') }}\\n"}], "diagnostics": []}'
        ),
        (
            '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
            '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
            "select acct_id, amount as o_delta, '__INF_LIT_001__' as source_host "
            'from {{ ref(\'stg_fin__src\') }}\\n"}], "diagnostics": []}'
        ),
    ]
    seen_messages: list[list[dict[str, str]]] = []

    def _caller(messages: list[dict[str, str]], _model: str) -> LlmResponse:
        seen_messages.append(messages)
        return LlmResponse(
            content=replies[len(seen_messages) - 1], input_tokens=50, output_tokens=20
        )

    def _dbt_check(files: list[object]) -> list[ConversionDiagnostic]:
        body = "\n".join(getattr(f, "content", "") for f in files)
        if "missing_stg" in body:
            return [
                ConversionDiagnostic.from_code(
                    "INF-VAL-003",
                    source_artifact=mapping.artifact_id,
                    target_path=Path("models/marts/fin/fct_delta.sql"),
                    severity=ErrorSeverity.ERROR,
                    message="Model depends on a node named 'missing_stg' which was not found.",
                )
            ]
        return []

    engine = HybridLlmEngine(llm_caller=_caller, dbt_validator=_dbt_check)
    result = engine.convert(mapping, prop, "postgres", cfg)
    assert len(seen_messages) == 2
    assert "missing_stg" in seen_messages[1][-1]["content"]
    assert "INF-VAL-003" in seen_messages[1][-1]["content"]
    assert result.status == "CONVERTED"
    assert "stg_fin__src" in result.files[0].content


def _two_stateful_mappings() -> list[MappingIR]:
    m1 = _stateful_mapping()
    m2 = m1.model_copy(
        deep=True,
        update={
            "mapping_name": "m_fin_delta_two",
            "nodes": [
                m1.nodes[0],
                m1.nodes[1].model_copy(
                    update={
                        "instance_name": "fct_delta_two",
                        "transformation_name": "fct_delta_two",
                    }
                ),
            ],
        },
    )
    return [m1, m2]


def test_cli_concurrency_runs_hybrid_mappings_in_parallel_preserving_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mappings = _two_stateful_mappings()
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, mappings, [])
    for prop in plan_corpus_hierarchies(mappings, [], ir_dir=ir_dir):
        approve_proposal_file(write_proposal_yaml(prop, prop_dir), ir_dir=ir_dir)

    barrier = threading.Barrier(2, timeout=5.0)
    threads_seen: set[int] = set()
    lock = threading.Lock()

    class _ParallelEngine(HybridLlmEngine):
        def convert(
            self,
            mapping_ir: MappingIR,
            proposal: object,
            target_dialect: str,
            project_config: ProjectConfig,
        ):
            with lock:
                threads_seen.add(threading.get_ident())
            barrier.wait()
            tgt = next(
                n.instance_name for n in mapping_ir.nodes if n.node_type == "Target Definition"
            )
            rel = f"models/marts/fin/{tgt}.sql"
            reply = (
                '{"files": [{"relative_path": "'
                + rel
                + '", "file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
                "select acct_id, 1 as o_delta, '__INF_LIT_001__' as source_host "
                'from {{ ref(\'stg_fin__src\') }}\\n"}], "diagnostics": []}'
            )
            sub = HybridLlmEngine(
                llm_config=self._llm_override,
                llm_caller=lambda _m, _model: LlmResponse(content=reply),
            )
            return sub.convert(mapping_ir, proposal, target_dialect, project_config)

    monkeypatch.setattr(infa_cli, "HybridLlmEngine", _ParallelEngine)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)
    capsys.readouterr()
    rc = main(
        [
            "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
            "--target-dialect", "postgres",
            "--dbt-dir", str(dbt_dir), "--mode", "hybrid", "--concurrency", "2",
            "--llm-base-url", GATEWAY_URL, "--allowed-api-hosts", GATEWAY_HOST,
            "--state-db", str(state_db), "--format", "json",
        ]
    )  # fmt: skip
    out = capsys.readouterr().out
    assert rc == 0
    assert len(threads_seen) == 2
    assert out.index("FIN/m_fin_delta") < out.index("FIN/m_fin_delta_two")


def test_cli_post_emit_dbt_compile_triggers_bounded_repair(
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
    approve_proposal_file(write_proposal_yaml(prop, prop_dir), ir_dir=ir_dir)

    replies = [
        (
            '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
            '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
            "select acct_id, 1 as o_delta, '__INF_LIT_001__' as source_host "
            'from {{ ref(\'broken_ref\') }}\\n"}], "diagnostics": []}'
        ),
        (
            '{"files": [{"relative_path": "models/marts/fin/fct_delta.sql", '
            '"file_kind": "sql_model", "content": "{{ config(materialized=\'table\') }}\\n'
            "select acct_id, 1 as o_delta, '__INF_LIT_001__' as source_host "
            'from {{ ref(\'fixed_ref\') }}\\n"}], "diagnostics": []}'
        ),
    ]
    call_count = 0

    def _caller(_msgs: list[dict[str, str]], _model: str) -> LlmResponse:
        nonlocal call_count
        call_count += 1
        return LlmResponse(content=replies[call_count - 1])

    class _InjectedEngine(HybridLlmEngine):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(llm_caller=_caller, **kwargs)

    compile_calls = 0

    def _fake_dbt_compile(root: Path, **_kwargs: object) -> DbtValidationResult:
        nonlocal compile_calls
        compile_calls += 1
        sql_text = (root / "models/marts/fin/fct_delta.sql").read_text(encoding="utf-8")
        if "broken_ref" in sql_text:
            return DbtValidationResult(
                dbt_available=True,
                diagnostics=[
                    ConversionDiagnostic.from_code(
                        "INF-VAL-003",
                        source_artifact=str(root),
                        message="models/marts/fin/fct_delta.sql depends on missing 'broken_ref'",
                    )
                ],
            )
        return DbtValidationResult(dbt_available=True, diagnostics=[])

    monkeypatch.setattr(infa_cli, "HybridLlmEngine", _InjectedEngine)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: "/usr/bin/dbt")
    monkeypatch.setattr(infa_cli, "run_dbt_compile", _fake_dbt_compile)
    capsys.readouterr()
    rc = main(
        [
            "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
            "--target-dialect", "postgres",
            "--dbt-dir", str(dbt_dir), "--mode", "hybrid", "--max-fix-attempts", "2",
            "--llm-base-url", GATEWAY_URL, "--allowed-api-hosts", GATEWAY_HOST,
            "--state-db", str(state_db), "--format", "json",
        ]
    )  # fmt: skip
    capsys.readouterr()
    assert rc == 0
    assert call_count == 2
    assert compile_calls == 2
    assert "fixed_ref" in (dbt_dir / "models/marts/fin/fct_delta.sql").read_text(encoding="utf-8")


def test_cli_invalid_concurrency_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mapping = _stateful_mapping()
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    write_ir_directory(ir_dir, [mapping], [])
    prop = plan_corpus_hierarchies([mapping], [], ir_dir=ir_dir)[0]
    approve_proposal_file(write_proposal_yaml(prop, prop_dir), ir_dir=ir_dir)
    rc = main(
        [
            "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
            "--target-dialect", "postgres",
            "--dbt-dir", str(tmp_path / "dbt"), "--mode", "hybrid", "--concurrency", "0",
            "--state-db", str(tmp_path / "s.db"),
        ]
    )  # fmt: skip
    err = capsys.readouterr().err
    assert rc == 1
    assert "--concurrency must be >= 1" in err
