from __future__ import annotations

import pytest

from odi2dbt.analyze.token_budget import (
    LiteralRedactor,
    chunk_mapping_ir,
    detect_unredacted_sensitive_literals,
)
from odi2dbt.convert.egress_guard import EgressBlockedError, validate_egress_url
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, MappingIR


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost:8000/v1",
        "https://localhost:8443/v1",
        "http://127.0.0.1:4000/v1",
        "http://[::1]:4000/v1",
    ],
)
def test_egress_guard_allows_loopback_without_extra_config(url: str) -> None:
    assert validate_egress_url(url) == url


def test_egress_guard_allows_exact_gateway_fqdn_over_https(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_ALLOWED_HOSTS", "llm-gateway.example.internal")
    url = "https://llm-gateway.example.internal/v1"
    assert validate_egress_url(url) == url

    with pytest.raises(EgressBlockedError) as exc_http:
        validate_egress_url("http://llm-gateway.example.internal/v1")
    assert exc_http.value.diagnostic.code == "ODI-SEC-001"

    with pytest.raises(EgressBlockedError) as exc_spoof:
        validate_egress_url("https://llm-gateway.evil-saas.com/v1")
    assert exc_spoof.value.diagnostic.code == "ODI-SEC-001"


@pytest.mark.parametrize(
    "url",
    [
        "https://api.openai.com/v1",
        "https://api.anthropic.com/v1",
        "https://generativelanguage.googleapis.com/v1beta",
        "https://user:secret@llm-gateway.example.internal/v1",
        "https://169.254.169.254/latest/meta-data",
        "https://10.20.30.40/v1",
        "ftp://localhost:21/v1",
        "",
    ],
)
def test_egress_guard_blocks_external_unlisted_credentials_and_metadata_urls(
    url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_egress_url(url)
    assert exc_info.value.diagnostic.code == "ODI-SEC-001"


@pytest.mark.parametrize(
    "bad_entry",
    [
        "*.example.internal",
        "llm-gateway",
        "8.8.8.8",
        "169.254.169.254",
    ],
)
def test_egress_guard_rejects_unsafe_allowlist_entries(bad_entry: str) -> None:
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_egress_url("https://llm-gateway.example.internal/v1", allowed_hosts=[bad_entry])
    assert exc_info.value.diagnostic.code == "ODI-SEC-001"


def test_egress_guard_allows_explicit_rfc1918_and_dev_override(monkeypatch: pytest.MonkeyPatch) -> None:
    assert validate_egress_url("https://10.20.30.40/v1", allowed_hosts=["10.20.30.40"]) == "https://10.20.30.40/v1"
    monkeypatch.delenv("LLM_ALLOW_EXTERNAL_EGRESS", raising=False)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_egress_url("https://api.openai.com/v1", allow_external_egress=True)
    assert "LLM_ALLOW_EXTERNAL_EGRESS=1" in exc_info.value.diagnostic.message
    monkeypatch.setenv("LLM_ALLOW_EXTERNAL_EGRESS", "1")
    assert (
        validate_egress_url("https://api.openai.com/v1", allow_external_egress=True)
        == "https://api.openai.com/v1"
    )


def test_literal_redaction_round_trip_and_sensitive_detection() -> None:
    raw = "WHERE EMAIL = 'ada.lovelace@corp.example' AND SSN = '123-45-6789' AND DT = TO_DATE(X, 'YYYYMMDD')"
    assert any(d.code == "ODI-SEC-002" for d in detect_unredacted_sensitive_literals(raw))

    redactor = LiteralRedactor()
    masked = redactor.redact_text(raw)
    assert "ada.lovelace@corp.example" not in masked
    assert "123-45-6789" not in masked
    assert "'YYYYMMDD'" in masked
    assert detect_unredacted_sensitive_literals(masked) == []

    restored = redactor.restore_text(masked)
    assert restored == raw


def test_topological_chunking_emits_odi_ana_001() -> None:
    comps = [
        ComponentIR(
            comp_id=str(i),
            name=f"COMP_{i}",
            comp_type="EXPRESSION" if 0 < i < 5 else "DATASTORE",
            role="SOURCE" if i == 0 else ("TARGET" if i == 5 else "TRANSFORM"),
            attributes=[
                AttributeIR(
                    attr_id=f"a{i}_{j}",
                    name=f"COL_{j}",
                    expression=f"COALESCE(COL_{j}, 'VALUE_{j}_LONG_PADDING')",
                )
                for j in range(15)
            ],
        )
        for i in range(6)
    ]
    conns = [
        ConnectionIR(from_comp=f"COMP_{i}", from_cp="O", to_comp=f"COMP_{i + 1}", to_cp="I")
        for i in range(5)
    ]
    m = MappingIR(
        source_file="big.xml",
        source_sha256="c" * 64,
        mapping_name="MAP_BIG",
        components=comps,
        connections=conns,
    )
    chunked = chunk_mapping_ir(m, max_input_tokens=300)
    assert chunked.was_chunked is True
    assert len(chunked.chunks) >= 2
    assert [d.code for d in chunked.diagnostics] == ["ODI-ANA-001"]
