from __future__ import annotations

import html
import re
from pathlib import Path

import pytest

try:
    from inf2dbt.core import redaction
except ModuleNotFoundError:
    from odi2dbt.core import redaction

LiteralRedactor = redaction.LiteralRedactor
FIXTURES_DIR = Path(__file__).resolve().parents[5] / "tests" / "fixtures"

CASES: list[tuple[str, list[str], list[str]]] = [
    ("WHERE name = 'JohnathanQPublic'", ["JohnathanQPublic"], ["WHERE name = '"]),
    ("TO_DATE(x, 'YYYY-MM-DD HH24:MI:SS')", [], ["'YYYY-MM-DD HH24:MI:SS'"]),
    ("IIF(flag = 'Y', 1, 0) || ''", [], ["'Y'", "''"]),
    ("x = 'O''Brien' AND y = 'two words'", ["Brien", "two words"], []),
    ("TIMESTAMP '{{ x }}' AS ts, 'SECRET1'", ["SECRET1", "{{ x }}"], ["TIMESTAMP '"]),
    ("-- don't\nSELECT 'SECRET2'", ["SECRET2", "don"], ["--", "SELECT '"]),
    ("/* it's */ 'SECRET3' /* plain */", ["SECRET3", "it"], ["/* plain */"]),
    ("{{ ref('stg_orders') }} where c = 'SECRET4'", ["SECRET4"], ["{{ ref('stg_orders') }}"]),
    ("{{ source('crm', 'accounts') }}", [], ["{{ source('crm', 'accounts') }}"]),
    ("{{ config(materialized='table', tags=['x']) }}", [], ["materialized='table'"]),
    ("{{ var('run_date', '2024-01-31') }}", ["2024-01-31"], ["var('run_date'"]),
    ("{% if x == 'SECRET5' %}y{% endif %}", ["SECRET5"], ["{% if x == '", "{% endif %}"]),
    ("{{ log(\"alice.smith@example.com\") }}", ["alice.smith@example.com"], ["{{ log("]),
    ("{# it's 'SECRET6' #}", ["SECRET6"], ["{#", "#}"]),
    ("WHERE a = 'SECRET7", ["SECRET7"], ["WHERE a = '"]),
    ('SELECT "CUSTOMER_ID" FROM t WHERE x = "Secret Value"', ["Secret Value"], ['"CUSTOMER_ID"']),
    ("IIF(X = 10000000146, 1, 0)", ["10000000146"], ["IIF(X = "]),
    ("ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1", ["Sup3rS3cretPw1"], ["ALTER USER etl"]),
    ("jdbc etl/Tiger123Secret@//db.corp.test:1521/svc", ["Tiger123Secret"], ["jdbc "]),
    ("host 10.45.12.88 and fd12:3456:789a::1:2", ["10.45.12.88", "fd12:3456:789a::1:2"], []),
]


@pytest.mark.parametrize(("text", "hidden", "kept"), CASES)
def test_redactor_masks_data_literals_and_restores_them(
    text: str, hidden: list[str], kept: list[str]
) -> None:
    red = LiteralRedactor("TST")
    masked = red.redact_text(text)
    for value in hidden:
        assert value not in masked
    for value in kept:
        assert value in masked
    assert red.restore_text(masked) == text
    assert red.redact_text(masked) == masked
    assert redaction.unmasked_literal_counts(masked) == {}
    assert redaction.prompt_leak_counts([masked]) == {}
    if masked != text:
        assert redaction.prompt_leak_counts([text])


def test_tokens_are_deterministic_and_prefixed() -> None:
    red = LiteralRedactor("INF")
    masked = red.redact_text("a = 'v1' or b = 'v2' or c = 'v1'")
    assert masked == "a = '__INF_LIT_001__' or b = '__INF_LIT_002__' or c = '__INF_LIT_001__'"
    assert red.mapping_count == 2
    with pytest.raises(ValueError):
        LiteralRedactor("inf")


def test_redact_obj_masks_secret_keys_whole_and_every_string() -> None:
    red = LiteralRedactor("TST")
    obj = {"password": "two words", "expr": ["a = 'b c'"], "n": 3, "name": "PORT_1"}
    out = red.redact_obj(obj)
    assert out["password"] == "__TST_LIT_001__"
    assert out["expr"] == ["a = '__TST_LIT_002__'"]
    assert out["n"] == 3 and out["name"] == "PORT_1"
    assert red.redact_value("") == "" and red.redact_value("__TST_LIT_001__") == "__TST_LIT_001__"


def _fixture_texts() -> list[str]:
    texts: list[str] = []
    for path in sorted((FIXTURES_DIR / "informatica").glob("*.[xX][mM][lL]")):
        raw = path.read_bytes().decode("cp1252", errors="replace")
        for m in re.finditer(r'(?:EXPRESSION|VALUE) ="([^"]*)"', raw):
            if "'" in html.unescape(m.group(1)) or "&apos;" in m.group(1):
                texts.append(html.unescape(m.group(1)))
    for path in sorted((FIXTURES_DIR / "odi").rglob("*.xml")):
        raw = path.read_bytes().decode("latin-1")
        texts.extend(t for t in re.findall(r"<!\[CDATA\[(.*?)\]\]>", raw, re.DOTALL) if "'" in t)
    return texts


def test_every_fixture_expression_round_trips_with_nothing_left_unmasked() -> None:
    texts = _fixture_texts()
    assert len(texts) > 100
    red = LiteralRedactor("TST")
    for text in texts:
        masked = red.redact_text(text)
        assert red.restore_text(masked) == text
        assert redaction.unmasked_literal_counts(masked) == {}, text[:200]


def test_prompt_leak_check_splits_operator_text_from_untrusted_data() -> None:
    block = re.compile(r"<data>\n(.*?)\n</data>", re.DOTALL)
    operator_text = "Keep every 'token' unchanged; never emit 'TODO'."
    assert redaction.prompt_leak_counts([operator_text], block) == {}
    assert redaction.prompt_leak_counts([operator_text]) == {"quoted_literal": 2}
    data = '<data>\n{"expr": "x = \'Secret Value\'"}\n</data>'
    assert redaction.prompt_leak_counts([operator_text + data], block) == {"quoted_literal": 1}
    assert redaction.prompt_leak_counts(["mail alice.smith@example.com"], block) == {"email": 1}
    assert redaction.prompt_leak_counts(["<data>\nnot json\n</data>"], block) == {
        "uninspectable_payload": 1
    }
    assert redaction.prompt_leak_counts([data], block, literals=False) == {}
    pii = '<data>\n{"e": "x = \'alice.smith@example.com\'"}\n</data>'
    assert redaction.prompt_leak_counts([pii], block, literals=False) == {"email": 1}
    assert redaction.format_leak_counts({"b": 1, "a": 2}) == "a=2, b=1"


@pytest.mark.parametrize(
    ("value", "allowed"), [("1", True), ("true", True), ("YES", True), ("0", False), ("", False)]
)
def test_operator_gate_needs_the_environment_setting(
    monkeypatch: pytest.MonkeyPatch, value: str, allowed: bool
) -> None:
    monkeypatch.setenv(redaction.OPERATOR_ALLOW_UNREDACTED_ENV, value)
    monkeypatch.setenv(redaction.OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV, value)
    assert redaction.operator_gate_problem() is None
    problem = redaction.operator_gate_problem(redact_literals=False, allow_external_egress=True)
    if allowed:
        assert problem is None
    else:
        assert problem is not None
        assert "LLM_ALLOW_UNREDACTED_PROMPTS=1" in problem
        assert "LLM_ALLOW_EXTERNAL_EGRESS=1" in problem


def test_scrubbing_keeps_keywords_users_and_hosts() -> None:
    raw = (
        "ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1; conn etl/Tiger123Secret@//db.corp.test:1521/s"
        " mail alice.smith@example.com https://svc:UrlPw1@gw.corp.internal/v1"
    )
    out = redaction.redact_secrets(raw)
    for secret in ("Sup3rS3cretPw1", "Tiger123Secret", "alice.smith@example.com", "UrlPw1"):
        assert secret not in out
    for kept in ("ALTER USER etl IDENTIFIED BY <redacted>", "etl/<credentials-removed>@//db"):
        assert kept in out
    assert "<redacted:email>" in out and "gw.corp.internal" in out
    assert redaction.redact_secrets(out) == out


@pytest.mark.parametrize(
    "mask", ["YYYY-MM-DD HH24:MI:SS", "yyyymmdd", "SYYYYMMDD", "YYYYY", "RRRRMON", "SSSSS", "FF6"]
)
def test_date_format_masks_are_harmless(mask: str) -> None:
    assert redaction._is_format_mask(mask)


@pytest.mark.parametrize("text", ["", "Y", "SECRET", "YYYY!", "HH3", "YYYY\u00df"])
def test_other_text_is_not_a_format_mask(text: str) -> None:
    assert not redaction._is_format_mask(text)


@pytest.mark.parametrize("unit", ["Y", "R", "S", "D"])
def test_format_mask_check_does_not_backtrack(unit: str) -> None:
    """The former regex needed exponential time here and hung on about 60 characters."""
    assert not redaction._is_format_mask(unit * 20_000 + "!")
