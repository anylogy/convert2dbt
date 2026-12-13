from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.egress_guard import check_prompt_for_leaks
from inf2dbt.convert.llm_engine import _UNTRUSTED_BLOCK_RE, HybridLlmEngine
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies

FIXTURES_DIR = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"
TOKEN_RE = re.compile(r"__INF_LIT_\d{3}__")
PLANTED = {
    "GVT_XFER_FROM_AGCY || &apos;00&apos; )": (
        "GVT_XFER_FROM_AGCY || &apos;{}&apos; )",
        "JohnathanQPublic",
    ),
    "CITY  ||  &apos;,  &apos; || STATE": ("CITY  ||  &apos;{}&apos; || STATE", "Sup3rS3cretPw1"),
}
UNSAFE_ENV = ("LLM_ALLOW_UNREDACTED_PROMPTS", "LLM_ALLOW_EXTERNAL_EGRESS")


@pytest.fixture(autouse=True)
def _no_operator_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in UNSAFE_ENV:
        monkeypatch.delenv(name, raising=False)


def _approved_project(tmp_path: Path) -> tuple[list[str], list[str]]:
    xml = (FIXTURES_DIR / "hhs_ehrp2biis_update.xml").read_text(encoding="utf-8")
    for old, (template, value) in PLANTED.items():
        assert old in xml
        xml = xml.replace(old, template.format(value))
    src = tmp_path / "planted.xml"
    src.write_text(xml, encoding="utf-8")
    st = ["--state-db", str(tmp_path / "s.db"), "--format", "json"]
    ir, prop = str(tmp_path / "ir"), str(tmp_path / "prop")
    assert main(["ingest", "--input", str(src), "--out-ir", ir, *st]) == 0
    assert main(["propose", "--ir-dir", ir, "--out-proposal", prop, *st]) == 0
    for p in Path(prop).glob("*.yml"):
        approve_proposal_file(p, ir_dir=Path(ir))
    convert = [
        "convert", "--proposal", prop, "--ir-dir", ir, "--target-dialect", "postgres",
        "--dbt-dir", str(tmp_path / "dbt"), "--mode", "hybrid",
        "--llm-base-url", GATEWAY_URL, "--allowed-api-hosts", GATEWAY_HOST,
    ]  # fmt: skip
    return convert, st


def _echo_tokens(request: dict[str, Any]) -> dict[str, Any]:
    user = request["messages"][-1]["content"]
    chunk = json.loads(user.split("<ir_data>\n", 1)[1].rsplit("\n</ir_data>", 1)[0])["chunk_id"]
    tokens = sorted(set(TOKEN_RE.findall(user)))
    cols = ",\n    ".join(f"'{t}' as c{i}" for i, t in enumerate(tokens)) or "1 as c0"
    body = "{{ config(materialized='view') }}\nselect\n    " + cols + "\n"
    path = f"models/marts/ehrp2biis/echo_{chunk}.sql"
    files = [{"relative_path": path, "file_kind": "sql_model", "content": body}]
    return {"status": 200, "reply_files": {"files": files, "diagnostics": []}}


def test_hybrid_convert_sends_no_planted_literal_and_restores_the_reply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    convert, st = _approved_project(tmp_path)
    interaction = {"request": {"method": "POST", "path": "/v1/chat/completions"}}
    gateway = replay_gateway(monkeypatch, [{**interaction, "response": _echo_tokens}] * 20)
    capsys.readouterr()
    rc = main([*convert, "--max-fix-attempts", "0", *st])
    out = capsys.readouterr().out

    assert rc == 0, out
    assert len(gateway.requests) > 1 and gateway.unexpected == []
    sent = [gateway.sent_text(i) for i in range(len(gateway.requests))]
    for text in sent:
        for _template, value in PLANTED.values():
            assert value not in text
        user = text.rsplit("<ir_data>\n", 1)[1].rsplit("\n</ir_data>", 1)[0]
        for s in re.findall(r"'((?:[^'\n]|'')*)'", "\n".join(_json_strings(json.loads(user)))):
            assert len(s) <= 1 or TOKEN_RE.fullmatch(s) or s.strip("YMDHS24I-:/ ") == "", s
    assert any(TOKEN_RE.search(t) for t in sent)
    for i in range(len(gateway.requests)):
        leaks = check_prompt_for_leaks(
            gateway.messages(i), enforce_redaction=True, data_block_re=_UNTRUSTED_BLOCK_RE
        )
        assert leaks == []

    models = {p.name: p.read_text(encoding="utf-8") for p in (tmp_path / "dbt").rglob("echo_*.sql")}
    assert models
    restored = "\n".join(models.values())
    for _template, value in PLANTED.values():
        assert f"'{value}'" in restored
    assert not TOKEN_RE.search(restored)
    for path in [tmp_path / "s.db", *(tmp_path / "dbt").rglob("*.jsonl")]:
        data = path.read_bytes()
        for _template, value in PLANTED.values():
            assert value.encode() not in data, path


def _json_strings(obj: Any) -> list[str]:
    if isinstance(obj, str):
        return [obj]
    if isinstance(obj, list):
        return [s for v in obj for s in _json_strings(v)]
    if isinstance(obj, dict):
        return [s for v in obj.values() for s in _json_strings(v)]
    return []


@pytest.mark.parametrize(
    ("flag", "env"),
    [
        ("--no-redact-literals", "LLM_ALLOW_UNREDACTED_PROMPTS"),
        ("--allow-external-egress", "LLM_ALLOW_EXTERNAL_EGRESS"),
    ],
)
def test_unsafe_flag_alone_is_refused_before_any_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    flag: str,
    env: str,
) -> None:
    convert, st = _approved_project(tmp_path)
    gateway = replay_gateway(monkeypatch, [])
    capsys.readouterr()

    assert main([*convert, flag, *st]) == 2
    err = capsys.readouterr().err
    assert f"{env}=1" in err and "flag alone cannot turn off" in err
    assert gateway.requests == [] and not (tmp_path / "dbt").exists()


def test_validate_external_egress_flag_needs_the_operator_setting(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["validate", "--dbt-dir", str(tmp_path / "dbt"), "--target-dialect", "postgres"]
    argv.append("--allow-external-egress")
    assert main(argv) == 2
    assert "LLM_ALLOW_EXTERNAL_EGRESS=1" in capsys.readouterr().err


def test_operator_setting_allows_unredacted_prompts_but_still_blocks_pii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    convert, st = _approved_project(tmp_path)
    monkeypatch.setenv("LLM_ALLOW_UNREDACTED_PROMPTS", "1")
    interaction = {"request": {"method": "POST", "path": "/v1/chat/completions"}}
    gateway = replay_gateway(monkeypatch, [{**interaction, "response": _echo_tokens}] * 20)
    capsys.readouterr()
    main([*convert, "--no-redact-literals", "--max-fix-attempts", "0", *st])
    capsys.readouterr()
    sent = "\n".join(gateway.sent_text(i) for i in range(len(gateway.requests)))
    assert "JohnathanQPublic" in sent and not TOKEN_RE.search(sent)


def _literal_mapping() -> MappingIR:
    return MappingIR(
        source_file="lit.xml",
        source_sha256="e" * 64,
        folder_name="FIN",
        mapping_name="m_lit",
        nodes=[
            NodeIR(
                instance_name="exp_lit",
                transformation_name="exp_lit",
                node_type="Expression",
                ports=[
                    PortIR(name="id", datatype="integer", port_type="INPUT/OUTPUT"),
                    PortIR(
                        name="o_name",
                        datatype="string",
                        port_type="OUTPUT",
                        expression="'JohnathanQPublic'",
                    ),
                ],
            ),
            NodeIR(
                instance_name="t_lit",
                transformation_name="t_lit",
                node_type="Target Definition",
                ports=[
                    PortIR(name="id", datatype="integer", port_type="INPUT"),
                    PortIR(name="o_name", datatype="string", port_type="INPUT"),
                ],
            ),
        ],
    )


@pytest.mark.parametrize("operator_allows", [False, True])
def test_engine_without_redaction_needs_the_operator_setting(
    monkeypatch: pytest.MonkeyPatch, operator_allows: bool
) -> None:
    if operator_allows:
        monkeypatch.setenv("LLM_ALLOW_UNREDACTED_PROMPTS", "1")
    gateway = replay_gateway(monkeypatch, [{"response": {"status": 500}}])
    mapping = _literal_mapping()
    prop = plan_corpus_hierarchies([mapping], [])[0]
    llm = LlmGatewayConfig(
        base_url=GATEWAY_URL, allowed_api_hosts=[GATEWAY_HOST], redact_literals=False
    )
    cfg = ProjectConfig(target_dialect="postgres", llm=llm)
    result = HybridLlmEngine().convert(mapping, prop, "postgres", cfg)
    codes = [d.code for d in result.diagnostics]
    if operator_allows:
        assert len(gateway.requests) == 1
        assert "JohnathanQPublic" in gateway.sent_text(0)
    else:
        assert gateway.requests == []
        assert "INF-SEC-002" in codes
        assert any("LLM_ALLOW_UNREDACTED_PROMPTS=1" in d.message for d in result.diagnostics)


def test_leak_check_reports_counts_never_values() -> None:
    payload = "<ir_data>\n{\"e\": \"x = 'JohnathanQPublic'\"}\n</ir_data>"
    messages = [{"role": "user", "content": payload}]
    leaks = check_prompt_for_leaks(
        messages, enforce_redaction=True, data_block_re=_UNTRUSTED_BLOCK_RE
    )
    assert [d.code for d in leaks] == ["INF-SEC-002"]
    assert "quoted_literal=1" in leaks[0].message
    assert "JohnathanQPublic" not in leaks[0].message
