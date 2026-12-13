from __future__ import annotations

from pathlib import Path

import pytest

from inf2dbt.analyze import token_budget
from inf2dbt.analyze.token_budget import LiteralRedactor, count_tokens, detect_sensitive_literals


@pytest.mark.parametrize(
    "secret",
    [
        "10000000146",
        "4111 1111 1111 1111",
        "TR330006100519786457841326",
        "DE89370400440532013000",
        "123 45 6789",
        "+90 532 123 45 67",
        "password=Hunter2!",
        "sk-abcdefghijklmnopqrstuvwx",
        "fd12:3456:789a::1:2",
    ],
)
def test_redactor_masks_pii_shapes_and_restores_them(secret: str) -> None:
    text = f"IIF(X = {secret}, 1, 0)"
    assert detect_sensitive_literals(text)
    red = LiteralRedactor()
    masked = red.redact_text(text)
    assert secret not in masked
    assert red.restore_text(masked) == text


@pytest.mark.parametrize(
    "harmless",
    [
        "20240131",
        "12345678901",
        "4111 1111 1111 1112",
        "DD_INSERT",
    ],
)
def test_redactor_leaves_ordinary_constants_alone(harmless: str) -> None:
    text = f"IIF(X = {harmless}, 1, 0)"
    assert LiteralRedactor().redact_text(text) == text


def test_token_count_never_downloads_without_seeded_cache(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []

    class _Boom:
        @staticmethod
        def get_encoding(name: str) -> None:
            calls.append(name)
            raise AssertionError("tiktoken must not be asked to load an uncached encoding")

    monkeypatch.setitem(__import__("sys").modules, "tiktoken", _Boom)
    token_budget._offline_encoder.cache_clear()
    monkeypatch.delenv("TIKTOKEN_CACHE_DIR", raising=False)
    assert count_tokens("a" * 30) == 10
    monkeypatch.setenv("TIKTOKEN_CACHE_DIR", str(tmp_path))
    token_budget._offline_encoder.cache_clear()
    assert count_tokens("a" * 30) == 10
    assert calls == []
    token_budget._offline_encoder.cache_clear()
