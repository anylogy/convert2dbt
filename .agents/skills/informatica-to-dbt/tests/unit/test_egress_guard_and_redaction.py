from __future__ import annotations

from pathlib import Path

import pytest

from inf2dbt.analyze.token_budget import (
    LiteralRedactor,
    chunk_mapping_ir,
    prune_mapping_ir,
)
from inf2dbt.convert.egress_guard import (
    EgressBlockedError,
    check_prompt_for_leaks,
    validate_api_endpoint,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.diagnostics import ErrorKind, ErrorSeverity


def test_egress_guard_allows_loopback_and_exact_internal_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    for url in ("http://localhost:4000/v1", "http://127.0.0.1:8080/v1", "https://[::1]/v1"):
        assert validate_api_endpoint(url) == url
    hosts = ["llm-gateway.example.internal", "10.12.34.56", "fd12::1"]
    for url in (
        "https://llm-gateway.example.internal/v1",
        "https://10.12.34.56:4000/v1",
        "https://[fd12::1]/v1",
    ):
        assert validate_api_endpoint(url, allowed_api_hosts=hosts) == url


@pytest.mark.parametrize(
    ("url", "hosts", "reason"),
    [
        ("http://llm-gateway.example.internal/v1", ["llm-gateway.example.internal"], "plain-http"),
        ("https://10.12.34.56/v1", [], "not listed"),
        ("https://llm-gateway/v1", ["llm-gateway"], "bare host"),
        ("https://llm.example.internal/v1", ["*.example.internal"], "wildcards"),
        ("https://8.8.8.8/v1", ["8.8.8.8"], "IP literals"),
        (
            "https://u:p@llm-gateway.example.internal/v1",
            ["llm-gateway.example.internal"],
            "credentials",
        ),
        ("", [], "No LLM endpoint"),
    ],
)
def test_egress_guard_rejects_unsafe_endpoints_and_allowlists(
    url: str, hosts: list[str], reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_api_endpoint(url, allowed_api_hosts=hosts)
    assert reason in exc_info.value.diagnostic.message


@pytest.mark.parametrize(
    "blocked_url",
    [
        "https://api.openai.com/v1",
        "https://api.anthropic.com/v1",
        "https://generativelanguage.googleapis.com/v1beta",
        "http://8.8.8.8/v1",
        "ftp://llm-gateway/v1",
        "not-a-url",
    ],
)
def test_egress_guard_blocks_external_saas_and_emits_inf_sec_001(blocked_url: str) -> None:
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_api_endpoint(blocked_url)
    diag = exc_info.value.diagnostic
    assert diag.code == "INF-SEC-001"
    assert diag.kind == ErrorKind.SECURITY
    assert diag.severity == ErrorSeverity.ERROR


def test_egress_guard_explicit_sandbox_override(monkeypatch: pytest.MonkeyPatch) -> None:
    url = "https://api.openai.com/v1"
    monkeypatch.delenv("LLM_ALLOW_EXTERNAL_EGRESS", raising=False)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_api_endpoint(url, allow_external_egress=True)
    assert "LLM_ALLOW_EXTERNAL_EGRESS=1" in exc_info.value.diagnostic.message
    monkeypatch.setenv("LLM_ALLOW_EXTERNAL_EGRESS", "1")
    assert validate_api_endpoint(url, allow_external_egress=True) == url


def test_egress_guard_gateway_fqdn_requires_allowlist_env_or_arg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corp_url = "https://llm-gateway.example.internal/v1"
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)

    with pytest.raises(EgressBlockedError) as exc_info:
        validate_api_endpoint(corp_url)
    assert exc_info.value.diagnostic.code == "INF-SEC-001"

    monkeypatch.setenv("LLM_ALLOWED_HOSTS", "llm-gateway.example.internal")
    assert validate_api_endpoint(corp_url) == corp_url

    monkeypatch.setenv("LLM_ALLOWED_HOSTS", "*.example.internal")
    with pytest.raises(EgressBlockedError):
        validate_api_endpoint(corp_url)
    monkeypatch.setenv("LLM_ALLOWED_HOSTS", "llm-gateway.example.internal")

    with pytest.raises(EgressBlockedError):
        validate_api_endpoint("https://api.openai.com/v1")


def test_literal_redactor_reversible_roundtrip_and_leak_check() -> None:
    sample_sql = (
        "SELECT * FROM prod-db.finance.corp "
        "WHERE host_ip = '10.45.12.88' "
        "AND contact = 'alice.smith@example.com' "
        "AND ssn = '123-45-6789' "
        "AND tckn = '12345678901' "
        "AND iban = 'TR330006100519786457841326' "
        "AND backup_ip = '10.45.12.88'"
    )
    redactor = LiteralRedactor()
    masked = redactor.redact_text(sample_sql)

    assert "10.45.12.88" not in masked
    assert "alice.smith@example.com" not in masked
    assert "123-45-6789" not in masked
    assert "12345678901" not in masked
    assert "TR330006100519786457841326" not in masked
    assert "prod-db.finance.corp" not in masked
    assert "__INF_LIT_001__" in masked
    assert masked.count("'__INF_LIT_001__'") == 2
    assert check_prompt_for_leaks(masked, enforce_redaction=True) == []
    leaks = check_prompt_for_leaks(sample_sql, enforce_redaction=True)
    assert len(leaks) == 1
    assert leaks[0].code == "INF-SEC-002"
    assert redactor.restore_text(masked) == sample_sql


def test_ir_pruning_subgraph_and_topological_chunking(employees_xml_path: Path) -> None:
    mapping = normalize_bundles(
        [split_powermart_xml(load_powermart_xml(employees_xml_path))]
    ).mappings[0]

    pruned_sub = prune_mapping_ir(mapping, subgraph="dim_departments_INS")
    sub_names = {n["instance"] for n in pruned_sub["nodes"]}
    assert "dim_departments_INS" in sub_names
    assert "AGGTRANS" in sub_names
    assert "dim_party" not in sub_names
    assert "Exp_2" not in sub_names

    budget = chunk_mapping_ir(mapping, max_input_tokens=300)
    assert budget.was_chunked is True
    assert len(budget.chunks) >= 2
    assert any(d.code == "INF-ANA-001" for d in budget.diagnostics)
