"""Replay OpenAI-compatible LLM gateway replies in tests, with no network (#15).

Only the HTTP transport is replaced. The real engine, the openai client, the egress
request hook, the prompt packs, literal redaction and the reply checks all run.

A cassette is a YAML file in `gateway_cassettes/` with an ordered list of interactions.
Each interaction names the request it expects (method and URL path) and the response:

    interactions:
      - request: {method: POST, path: /v1/chat/completions}
        response:
          status: 200
          reply_files:            # the chat reply: a JSON object of files
            models/marts/x.sql: "select ..."
      - request: {method: POST, path: /v1/chat/completions}
        response: {status: 307, headers: {location: "https://elsewhere.test/v1"}}

`reply` (a raw reply string) or `json` (a raw body) can stand in for `reply_files`.
An inline interaction (a list passed to replay_gateway) may give `response` as a function
of the decoded request body that returns such a spec, to echo what the request carried.
A request the cassette does not expect fails the test, and the real socket transport
is disabled, so a test can never reach a network.

The scripted cassettes are checked against replies recorded from the real gateway
(`recorded_*.yml`, written by `scripts/record_gateway_replies.py` inside the air gap) in
`test_gateway_recordings.py`. Until recordings are committed, those checks are skipped.

This file is identical in informatica-to-dbt and odi-to-dbt; keep the copies in step.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx2
import openai
import pytest
import yaml

CASSETTE_DIR = Path(__file__).parent / "gateway_cassettes"
GATEWAY_HOST = "llm-gateway.example.internal"
GATEWAY_URL = f"https://{GATEWAY_HOST}/v1"


def chat_completion(
    content: str, *, prompt_tokens: int = 100, completion_tokens: int = 40
) -> dict[str, Any]:
    """An OpenAI chat-completions response body carrying `content`."""
    return {
        "id": "chatcmpl-replay",
        "object": "chat.completion",
        "created": 0,
        "model": "qwen3-coder",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": content},
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


class ReplayTransport(httpx2.BaseTransport):
    """Answers each request with the next cassette interaction and records the request."""

    def __init__(self, interactions: list[dict[str, Any]], name: str) -> None:
        self.name = name
        self._pending = list(interactions)
        self.requests: list[dict[str, Any]] = []
        self.unexpected: list[str] = []

    def handle_request(self, request: httpx2.Request) -> httpx2.Response:
        body = request.read()
        self.requests.append(
            {
                "method": request.method,
                "url": str(request.url),
                "json": json.loads(body) if body else None,
            }
        )
        problem = None
        if not self._pending:
            problem = (
                f"cassette '{self.name}' has no interaction left for {request.method} {request.url}"
            )
        else:
            expected = self._pending.pop(0)
            want = expected.get("request", {})
            if want.get("method", "POST") != request.method or want.get("path") not in (
                None,
                request.url.path,
            ):
                problem = (
                    f"cassette '{self.name}' expected {want.get('method', 'POST')} "
                    f"{want.get('path')}, got {request.method} {request.url.path}"
                )
        if problem:
            self.unexpected.append(problem)
            raise AssertionError(problem)
        spec = expected["response"]
        if callable(spec):
            spec = spec(self.requests[-1]["json"])
        return _response(spec)

    @property
    def remaining(self) -> int:
        return len(self._pending)

    def messages(self, index: int) -> list[dict[str, str]]:
        """The chat messages of request `index`."""
        return self.requests[index]["json"]["messages"]

    def sent_text(self, index: int) -> str:
        return "\n".join(m["content"] for m in self.messages(index))


def _response(spec: dict[str, Any]) -> httpx2.Response:
    status = int(spec.get("status", 200))
    headers = dict(spec.get("headers") or {})
    if "reply_files" in spec:
        return httpx2.Response(
            status, headers=headers, json=chat_completion(json.dumps(spec["reply_files"]))
        )
    if "reply" in spec:
        return httpx2.Response(status, headers=headers, json=chat_completion(spec["reply"]))
    if "json" in spec:
        return httpx2.Response(status, headers=headers, json=spec["json"])
    return httpx2.Response(status, headers=headers)


def load_cassette(name: str) -> list[dict[str, Any]]:
    data = yaml.safe_load((CASSETTE_DIR / f"{name}.yml").read_text(encoding="utf-8"))
    return list(data.get("interactions") or [])


def replay_gateway(
    monkeypatch: pytest.MonkeyPatch, cassette: str | list[dict[str, Any]]
) -> ReplayTransport:
    """Route every openai HTTP client built from now on to a replay of `cassette`."""
    interactions = load_cassette(cassette) if isinstance(cassette, str) else cassette
    transport = ReplayTransport(interactions, cassette if isinstance(cassette, str) else "inline")
    real_client = openai.DefaultHttpxClient

    def _client(*args: Any, **kwargs: Any) -> Any:
        kwargs["transport"] = transport
        return real_client(*args, **kwargs)

    def _no_network(self: Any, request: httpx2.Request) -> httpx2.Response:
        raise AssertionError(f"Real network request attempted in a replay test: {request.url}")

    monkeypatch.setattr(openai, "DefaultHttpxClient", _client)
    monkeypatch.setattr(httpx2.HTTPTransport, "handle_request", _no_network)
    return transport
