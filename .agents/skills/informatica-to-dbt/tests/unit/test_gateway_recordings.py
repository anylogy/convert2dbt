from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx2
import openai
import pytest
import yaml
from gateway_record import (
    CASSETTE_DIR,
    RECORDED_PREFIX,
    GatewaySettings,
    format_mismatches,
    load_document,
    recorded_cassettes,
)
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, _response, chat_completion, replay_gateway
from gateway_scenarios import SCENARIOS, SKILL, UNKNOWN_MODEL

SKILL_DIR = Path(__file__).resolve().parents[2]
REPLAY_SETTINGS = GatewaySettings(
    base_url=GATEWAY_URL, allowed_hosts=[GATEWAY_HOST], model="qwen3-coder"
)
NO_RECORDINGS = (
    "no recorded cassettes yet: run scripts/record_gateway_replies.py inside the air gap (#68)"
)
API_KEY = "sk-record-secret-0123456789"
RECORDED = recorded_cassettes()
SCRIPTED = sorted(p for p in CASSETTE_DIR.glob("*.yml") if not p.name.startswith(RECORDED_PREFIX))


def _recorder() -> ModuleType:
    path = SKILL_DIR / "scripts" / "record_gateway_replies.py"
    spec = importlib.util.spec_from_file_location("record_gateway_replies", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path", RECORDED or [None], ids=lambda p: p.stem if p else "none")
def test_recorded_replies_replay_through_the_engine(
    path: Path | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if path is None:
        pytest.skip(NO_RECORDINGS)
    doc = load_document(path)
    assert doc["source"] == "recorded" and doc["skill"] == SKILL
    scenario = SCENARIOS[doc["scenario"]]
    gateway = replay_gateway(monkeypatch, path.stem)
    result = scenario.run(REPLAY_SETTINGS)

    assert gateway.unexpected == [] and gateway.remaining == 0
    assert scenario.transport_failed(result) == scenario.expect_error


def _bodies(paths: list[Path], *, errors: bool) -> list[Any]:
    out = []
    for p in paths:
        for i in load_document(p).get("interactions") or []:
            spec = i["response"]
            if (int(spec.get("status", 200)) >= 400) == errors and "json" in spec:
                out.append(spec["json"])
    return out


def test_scripted_cassettes_match_the_recorded_format() -> None:
    if not RECORDED:
        pytest.skip(NO_RECORDINGS)
    pools = {False: _bodies(RECORDED, errors=False), True: _bodies(RECORDED, errors=True)}
    problems: list[str] = []
    for path in SCRIPTED:
        for n, interaction in enumerate(load_document(path).get("interactions") or []):
            spec = interaction["response"]
            response = _response(spec)
            if not response.content:
                continue
            pool = pools[response.status_code >= 400]
            if not pool:
                continue
            found = [format_mismatches(response.json(), recorded) for recorded in pool]
            if all(found):
                problems.append(f"{path.name} interaction {n}: {min(found, key=len)}")
    assert problems == []


def test_format_check_accepts_the_same_structure() -> None:
    recorded = chat_completion("other text", prompt_tokens=7, completion_tokens=3)
    recorded["system_fingerprint"] = "fp"
    assert format_mismatches(chat_completion("x"), recorded) == []


def test_format_check_finds_a_changed_reply() -> None:
    recorded = chat_completion("x")
    recorded["choices"][0]["message"]["content"] = [{"type": "text", "text": "x"}]
    del recorded["usage"]
    found = format_mismatches(chat_completion("x"), recorded)
    assert "body.choices[0].message.content: scripted string, recorded array" in found
    assert "body.usage: missing in the recorded reply" in found


def _simulated_gateway(
    monkeypatch: pytest.MonkeyPatch, *, error_text: str = "not found"
) -> list[str]:
    seen: list[str] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.read())
        seen.append(body["model"])
        if body["model"] == UNKNOWN_MODEL:
            return httpx2.Response(
                404,
                json={
                    "error": {
                        "message": f"model {UNKNOWN_MODEL} {error_text}",
                        "type": "invalid_request_error",
                    }
                },
            )
        reply = chat_completion("{}")
        reply.update(id="chatcmpl-live-42", created=1765000000, system_fingerprint="fp_live")
        return httpx2.Response(200, json=reply)

    real_client = openai.DefaultHttpxClient

    def _client(*args: Any, **kwargs: Any) -> Any:
        kwargs["transport"] = httpx2.MockTransport(handler)
        return real_client(*args, **kwargs)

    def _no_network(self: Any, request: httpx2.Request) -> httpx2.Response:
        raise AssertionError(f"Real network request attempted: {request.url}")

    monkeypatch.setattr(openai, "DefaultHttpxClient", _client)
    monkeypatch.setattr(httpx2.HTTPTransport, "handle_request", _no_network)
    monkeypatch.setenv("LLM_API_KEY", API_KEY)
    return seen


def _record(out_dir: Path, *extra: str) -> int:
    return _recorder().main(
        [
            "--base-url", GATEWAY_URL, "--allowed-hosts", GATEWAY_HOST,
            "--model", "qwen3-coder", "--out-dir", str(out_dir), *extra,
        ]
    )  # fmt: skip


def test_recorder_writes_sanitized_cassettes_that_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _simulated_gateway(monkeypatch)
    assert _record(tmp_path) == 0
    capsys.readouterr()

    files = sorted(tmp_path.glob("*.yml"))
    assert [f.name for f in files] == sorted(f"{RECORDED_PREFIX}{n}.yml" for n in SCENARIOS)
    for f in files:
        text = f.read_text(encoding="utf-8")
        assert API_KEY not in text
        assert "authorization" not in text.lower() and "cookie" not in text.lower()
        assert "chatcmpl-live-42" not in text and "fp_live" not in text and "1765000000" not in text
        doc = yaml.safe_load(text)
        assert (
            doc["source"] == "recorded" and doc["skill"] == SKILL and doc["model"] == "qwen3-coder"
        )
        for interaction in doc["interactions"]:
            assert set(interaction["request"]) == {"method", "path"}
            assert set(interaction["response"]) <= {"status", "headers", "json"}
    rejected = yaml.safe_load(
        (tmp_path / f"{RECORDED_PREFIX}rejected.yml").read_text(encoding="utf-8")
    )
    assert [i["response"]["status"] for i in rejected["interactions"]] == [404]

    monkeypatch.undo()
    for f in files:
        doc = yaml.safe_load(f.read_text(encoding="utf-8"))
        with pytest.MonkeyPatch.context() as mp:
            gateway = replay_gateway(mp, doc["interactions"])
            scenario = SCENARIOS[doc["scenario"]]
            result = scenario.run(REPLAY_SETTINGS)
            assert gateway.unexpected == [] and gateway.remaining == 0
            assert scenario.transport_failed(result) == scenario.expect_error


def test_recorder_writes_nothing_when_a_reply_contains_the_api_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _simulated_gateway(monkeypatch, error_text=f"not found for key {API_KEY}")
    assert _record(tmp_path) == 1
    assert "API key" in capsys.readouterr().err
    assert list(tmp_path.glob("*.yml")) == []


def test_recorder_fails_closed_outside_the_allowlist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _simulated_gateway(monkeypatch)
    rc = _recorder().main(
        [
            "--base-url", "https://llm.elsewhere.example.test/v1", "--allowed-hosts", GATEWAY_HOST,
            "--model", "qwen3-coder", "--out-dir", str(tmp_path),
        ]
    )  # fmt: skip
    assert rc == 1
    assert "Nothing was written" in capsys.readouterr().err
    assert seen == []
    assert list(tmp_path.glob("*.yml")) == []


def test_recorder_needs_the_gateway_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for var in ("LLM_API_BASE_URL", "LLM_ALLOWED_HOSTS", "LLM_MODEL"):
        monkeypatch.delenv(var, raising=False)
    assert _recorder().main(["--out-dir", str(tmp_path)]) == 2
    assert "missing --base-url, --allowed-hosts, --model" in capsys.readouterr().err
