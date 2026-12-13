from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from test_fix_loop_scope import _convert_args, _make_project

from odi2dbt.cli import main
from odi2dbt.convert.egress_guard import check_prompt_for_leaks
from odi2dbt.convert.llm_engine import _UNTRUSTED_BLOCK_RE

TOKEN_RE = re.compile(r"__ODI_LIT_\d{3}__")
PLANTED = "JohnathanQPublic"
UNSAFE_ENV = ("LLM_ALLOW_UNREDACTED_PROMPTS", "LLM_ALLOW_EXTERNAL_EGRESS")
HYBRID = ["--mode", "hybrid", "--llm-base-url", GATEWAY_URL, "--allowed-api-hosts", GATEWAY_HOST]


@pytest.fixture(autouse=True)
def _no_operator_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in UNSAFE_ENV:
        monkeypatch.delenv(name, raising=False)


def _plant_literal(data: dict[str, Any]) -> None:
    target = next(c for c in data["components"] if c["role"] == "TARGET")
    attr = target["attributes"][0]
    src = attr["expression"]
    attr["expression"] = f"CASE WHEN '{PLANTED}' <> 'x y' THEN {src} ELSE {src} END"
    attr["parsed_expression"] = f"CASE WHEN '{PLANTED}' <> 'x y' THEN @{{R0}} ELSE @{{R0}} END"


def _echo_draft(request: dict[str, Any]) -> dict[str, Any]:
    user = request["messages"][-1]["content"]
    blocks = {
        m.group(1): m.group(2)
        for m in re.finditer(r'<untrusted_data name="([^"]*)">\n(.*?)\n</untrusted_data>', user, re.S)
    }
    return {"status": 200, "reply": blocks["draft_files"]}


def test_hybrid_convert_sends_no_planted_literal_and_restores_the_reply(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, edit_ir=_plant_literal)
    draft = {p.name: p.read_text(encoding="utf-8") for p in paths["dbt"].rglob("*.sql")}
    assert any(f"'{PLANTED}'" in body for body in draft.values())
    interaction = {"request": {"method": "POST", "path": "/v1/chat/completions"}}
    gateway = replay_gateway(monkeypatch, [{**interaction, "response": _echo_draft}])
    capsys.readouterr()
    rc = main(_convert_args(paths, *HYBRID, "--max-fix-attempts", "0", "--force"))
    out = capsys.readouterr().out

    assert rc == 0, out
    assert len(gateway.requests) == 1 and gateway.unexpected == []
    sent = gateway.sent_text(0)
    assert PLANTED not in sent and "x y" not in sent
    assert TOKEN_RE.search(sent)
    leaks = check_prompt_for_leaks(
        gateway.messages(0), enforce_redaction=True, data_block_re=_UNTRUSTED_BLOCK_RE
    )
    assert leaks == []
    after = {p.name: p.read_text(encoding="utf-8") for p in paths["dbt"].rglob("*.sql")}
    restored = "\n".join(after.values())
    assert f"'{PLANTED}'" in restored and "'x y'" in restored
    assert not TOKEN_RE.search(restored)


@pytest.mark.parametrize(
    ("flag", "env"),
    [
        ("--no-redact-literals", "LLM_ALLOW_UNREDACTED_PROMPTS"),
        ("--allow-external-egress", "LLM_ALLOW_EXTERNAL_EGRESS"),
    ],
)
def test_unsafe_flag_alone_is_refused_before_any_request(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    flag: str,
    env: str,
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path)
    gateway = replay_gateway(monkeypatch, [])
    capsys.readouterr()

    assert main(_convert_args(paths, *HYBRID, flag)) == 2
    err = capsys.readouterr().err
    assert f"{env}=1" in err and "flag alone cannot turn off" in err
    assert gateway.requests == []


def test_validate_external_egress_flag_needs_the_operator_setting(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["validate", "--dbt-dir", str(tmp_path / "dbt"), "--target-dialect", "duckdb"]
    assert main([*argv, "--allow-external-egress"]) == 2
    assert "LLM_ALLOW_EXTERNAL_EGRESS=1" in capsys.readouterr().err


def test_leak_check_reports_counts_never_values() -> None:
    payload = json.dumps({"e": f"x = '{PLANTED}'"})
    messages = [{"role": "user", "content": f'<untrusted_data name="ir">\n{payload}\n</untrusted_data>'}]
    leaks = check_prompt_for_leaks(messages, enforce_redaction=True, data_block_re=_UNTRUSTED_BLOCK_RE)
    assert [d.code for d in leaks] == ["ODI-SEC-002"]
    assert "quoted_literal=1" in leaks[0].message
    assert PLANTED not in leaks[0].message
