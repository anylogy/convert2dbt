"""Record real OpenAI-compatible gateway replies as replay cassettes, and check their format (#68).

Recording runs inside the air gap only, through `scripts/record_gateway_replies.py`.
Each scenario (in `gateway_scenarios.py`) runs the skill's real engine against the real
gateway; an httpx2 response hook copies every reply. The client keeps its allowlist,
request hook, CA bundle, no redirects and no retries.

A recorded cassette keeps only what replay needs: the method and URL path of each request,
and the status, content type and JSON body of each response. It never keeps request
bodies (the prompts), the API key, the Authorization header or cookies. Volatile body
fields (`id`, `created`, `system_fingerprint`) are replaced, and a cassette that still
contains the API key is not written.

The same scenario code replays the recordings in `test_gateway_recordings.py`, and
`format_mismatches` checks that the scripted cassettes use the recorded reply format.

This file is identical in informatica-to-dbt and odi-to-dbt; keep the copies in step.
"""

from __future__ import annotations

import contextlib
import datetime as dt
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import openai
import yaml

CASSETTE_DIR = Path(__file__).parent / "gateway_cassettes"
RECORDED_PREFIX = "recorded_"
VOLATILE_FIELDS = {"id": "chatcmpl-recorded", "created": 0, "system_fingerprint": "recorded"}
SAFE_HEADERS = ("content-type",)


@dataclass(frozen=True)
class GatewaySettings:
    base_url: str
    allowed_hosts: list[str]
    model: str
    ca_bundle: str | None = None
    api_key: str | None = None
    timeout: float = 120.0


@dataclass(frozen=True)
class Scenario:
    """One recorded run of the real engine.

    `run` returns the engine result; `transport_failed` says whether the engine reported
    a failed gateway call in it. A scenario with `expect_error` records a rejected request.
    """

    name: str
    description: str
    run: Callable[[GatewaySettings], Any]
    transport_failed: Callable[[Any], bool]
    expect_error: bool = False


class RecordingError(RuntimeError):
    """Recording stopped; nothing was written."""


@contextlib.contextmanager
def capture_replies() -> Iterator[list[dict[str, Any]]]:
    """Copy every response of the openai HTTP clients built inside the block."""
    captured: list[dict[str, Any]] = []
    real_client = openai.DefaultHttpxClient

    def _on_response(response: Any) -> None:
        response.read()
        try:
            body = response.json()
        except ValueError:
            body = None
        captured.append(
            {
                "request": {
                    "method": response.request.method,
                    "path": response.request.url.path,
                },
                "response": {
                    "status": response.status_code,
                    "headers": {
                        h: response.headers[h] for h in SAFE_HEADERS if h in response.headers
                    },
                    **({"json": body} if body is not None else {}),
                },
            }
        )

    def _client(*args: Any, **kwargs: Any) -> Any:
        hooks = {k: list(v) for k, v in (kwargs.get("event_hooks") or {}).items()}
        hooks.setdefault("response", []).append(_on_response)
        kwargs["event_hooks"] = hooks
        return real_client(*args, **kwargs)

    openai.DefaultHttpxClient = _client
    try:
        yield captured
    finally:
        openai.DefaultHttpxClient = real_client


def _scrub(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            k: (VOLATILE_FIELDS[k] if k in VOLATILE_FIELDS else _scrub(v)) for k, v in value.items()
        }
    if isinstance(value, list):
        return [_scrub(v) for v in value]
    return value


def record_scenarios(
    scenarios: list[Scenario],
    settings: GatewaySettings,
    *,
    out_dir: Path,
    skill: str,
) -> list[Path]:
    """Run every scenario against the gateway; write the cassettes only if all succeed."""
    from importlib.metadata import version

    documents: dict[Path, str] = {}
    for scenario in scenarios:
        with capture_replies() as replies:
            try:
                result = scenario.run(settings)
            except Exception as exc:
                raise RecordingError(
                    f"scenario '{scenario.name}' failed before a reply ({type(exc).__name__}: "
                    f"{exc}); check the URL, the allowlist and the CA bundle."
                ) from exc
        if not replies:
            raise RecordingError(f"scenario '{scenario.name}' got no reply from the gateway.")
        statuses = [r["response"]["status"] for r in replies]
        if scenario.expect_error:
            if all(s < 400 for s in statuses):
                raise RecordingError(
                    f"scenario '{scenario.name}' expected a rejected request, got {statuses}."
                )
        elif scenario.transport_failed(result) or any(s >= 400 for s in statuses):
            raise RecordingError(
                f"scenario '{scenario.name}' got a failed gateway call ({statuses})."
            )
        doc = {
            "source": "recorded",
            "skill": skill,
            "scenario": scenario.name,
            "description": scenario.description,
            "recorded_at": dt.date.today().isoformat(),
            "model": settings.model,
            "openai_version": version("openai"),
            "interactions": _scrub(replies),
        }
        text = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=100)
        if settings.api_key and settings.api_key in text:
            raise RecordingError(
                f"scenario '{scenario.name}': a reply contains the API key; nothing written."
            )
        documents[out_dir / f"{RECORDED_PREFIX}{scenario.name}.yml"] = text
    out_dir.mkdir(parents=True, exist_ok=True)
    for path, text in documents.items():
        path.write_text(text, encoding="utf-8")
    return list(documents)


def load_document(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def recorded_cassettes(cassette_dir: Path = CASSETTE_DIR) -> list[Path]:
    return sorted(cassette_dir.glob(f"{RECORDED_PREFIX}*.yml"))


def format_mismatches(scripted: Any, recorded: Any, where: str = "body") -> list[str]:
    """Where the scripted value's structure differs from the recorded one.

    Every key of a scripted object must exist in the recorded object with the same JSON
    type; lists are compared by their first element. Extra recorded keys are allowed.
    """

    def _kind(v: Any) -> str:
        if v is None:
            return "null"
        if isinstance(v, bool):
            return "boolean"
        if isinstance(v, int | float):
            return "number"
        return {str: "string", list: "array", dict: "object"}.get(type(v), type(v).__name__)

    if _kind(scripted) != _kind(recorded):
        return [f"{where}: scripted {_kind(scripted)}, recorded {_kind(recorded)}"]
    out: list[str] = []
    if isinstance(scripted, dict):
        for key, value in scripted.items():
            if key not in recorded:
                out.append(f"{where}.{key}: missing in the recorded reply")
            else:
                out.extend(format_mismatches(value, recorded[key], f"{where}.{key}"))
    elif isinstance(scripted, list) and scripted and recorded:
        out.extend(format_mismatches(scripted[0], recorded[0], f"{where}[0]"))
    return out
