#!/usr/bin/env python3
"""Record real OpenAI-compatible gateway replies as replay cassettes for the tests (#68).

Run inside the air gap, from the skill folder, in the dev environment:

    LLM_API_KEY=... uv run --offline --no-sync python scripts/record_gateway_replies.py \
        --base-url https://<gateway>/v1 --allowed-hosts <gateway host> --model <model>

Each scenario in tests/unit/gateway_scenarios.py runs the real engine on a synthetic
mapping. The cassettes go to tests/unit/gateway_cassettes/recorded_<scenario>.yml and are
written only if every scenario succeeds. Outside the allowlist nothing is sent or written.
The API key is read from LLM_API_KEY only, never from the command line.

Record again after a gateway, LiteLLM, vLLM, model, or openai upgrade, then run the tests.
This file is identical in informatica-to-dbt and odi-to-dbt; keep the copies in step.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

SKILL_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL_DIR / "tests" / "unit"))

from gateway_record import (  # noqa: E402
    CASSETTE_DIR,
    GatewaySettings,
    RecordingError,
    record_scenarios,
)
from gateway_scenarios import SCENARIOS, SKILL  # noqa: E402


def _hosts(raw: str | None) -> list[str]:
    return [h.strip() for h in (raw or "").split(",") if h.strip()]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Record real LLM gateway replies as cassettes.")
    parser.add_argument("--base-url", default=os.environ.get("LLM_API_BASE_URL"))
    parser.add_argument(
        "--allowed-hosts",
        default=os.environ.get("LLM_ALLOWED_HOSTS"),
        help="Comma-separated gateway hosts (default: $LLM_ALLOWED_HOSTS).",
    )
    parser.add_argument("--model", default=os.environ.get("LLM_MODEL"))
    parser.add_argument("--ca-bundle", default=os.environ.get("LLM_CA_BUNDLE"))
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument(
        "--scenario",
        action="append",
        choices=sorted(SCENARIOS),
        help="Record only this scenario (repeatable; default: all).",
    )
    parser.add_argument("--out-dir", type=Path, default=CASSETTE_DIR)
    args = parser.parse_args(argv)

    missing = [
        flag
        for flag, value in (
            ("--base-url", args.base_url),
            ("--allowed-hosts", args.allowed_hosts),
            ("--model", args.model),
        )
        if not value
    ]
    if missing:
        print(f"error: missing {', '.join(missing)} or its LLM_* variable.", file=sys.stderr)
        return 2
    settings = GatewaySettings(
        base_url=args.base_url,
        allowed_hosts=_hosts(args.allowed_hosts),
        model=args.model,
        ca_bundle=args.ca_bundle,
        api_key=os.environ.get("LLM_API_KEY"),
        timeout=args.timeout,
    )
    names = args.scenario or list(SCENARIOS)
    try:
        written = record_scenarios(
            [SCENARIOS[n] for n in names], settings, out_dir=args.out_dir, skill=SKILL
        )
    except RecordingError as exc:
        print(f"error: {exc} Nothing was written.", file=sys.stderr)
        return 1
    for path in written:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
