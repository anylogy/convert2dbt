from __future__ import annotations

import pytest

from odi2dbt.analyze.token_budget import (
    LiteralRedactor,
    chunk_mapping_ir,
    detect_unredacted_sensitive_literals,
    find_sensitive_literals,
)
from odi2dbt.convert.egress_guard import EgressBlockedError, redact_url, validate_egress_url
from odi2dbt.models.ir import AttributeIR, ComponentIR, MappingIR


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        ("10000000146", "tckn"),
        ("4111111111111111", "card"),
        ("4111 1111 1111 1111", "card"),
        ("TR330006100519786457841326", "iban"),
        ("TR33 0006 1005 1978 6457 8413 26", "iban"),
        ("0532 123 45 67", "phone_tr"),
        ("+905321234567", "phone_tr"),
        ("user@corp.example", "email"),
        ("password=Hunter2x", "credential"),
        ("sk-abcdefghijklmnopqrstuvwxyz", "api_key"),
        ("123-45-6789", "ssn"),
        ("192.168.1.10", "ipv4"),
        ("fe80::1", "ipv6"),
    ],
)
def test_each_pii_shape_is_detected_and_redacted(value: str, kind: str) -> None:
    assert kind in find_sensitive_literals(f"x {value} y")
    red = LiteralRedactor()
    for text in (f"where a = {value}", f"{{{{ var('{value}') }}}}", f"-- note {value}"):
        out = red.redact_text(text)
        assert value not in out, (text, out)
        assert find_sensitive_literals(out) == []
        assert red.restore_text(out) == text


@pytest.mark.parametrize(
    "value",
    [
        "12345678901",
        "4111111111111112",
        "TR330006100519786457841327",
        "20240131",
        "999.1.1.1",
        "12:30:45",
        "1234567890123",
    ],
)
def test_harmless_constants_are_not_flagged(value: str) -> None:
    assert find_sensitive_literals(f"select {value} from t") == []
    assert LiteralRedactor().redact_text(f"select {value} as c from t") == f"select {value} as c from t"


def test_quoted_literals_redacted_but_structure_kept() -> None:
    red = LiteralRedactor()
    sql = (
        "{{ config(materialized='table') }}\n"
        "select to_char(d, 'YYYY-MM-DD') as d, decode(flag, 'Y', 'Ahmet Yilmaz', 'N') as n,\n"
        '"CUST_ID", "Acme Bank A.S." as label\n'
        "from {{ ref('stg_raw__customers') }}"
    )
    out = red.redact_text(sql)
    assert "Ahmet Yilmaz" not in out and "Acme Bank A.S." not in out
    assert "'YYYY-MM-DD'" in out and "'Y'" in out and "'N'" in out
    assert "ref('stg_raw__customers')" in out and "materialized='table'" in out
    assert '"CUST_ID"' in out
    assert red.restore_text(out) == sql


def test_sec002_blocks_payload_with_pii() -> None:
    diags = detect_unredacted_sensitive_literals("where TCKN = 10000000146", source_artifact="a")
    assert diags and diags[0].code == "ODI-SEC-002"
    assert "10000000146" not in diags[0].message


def test_prune_redacts_variable_values_and_km_options() -> None:
    m = MappingIR(
        source_file="d.xml",
        source_sha256="b" * 64,
        folder_name="F",
        mapping_name="M",
        components=[
            ComponentIR(
                comp_id="1",
                name="TGT",
                comp_type="DATASTORE",
                role="TARGET",
                table_name="T",
                attributes=[
                    AttributeIR(attr_id="a", name="A", direction="TARGET", expression="CASE WHEN X = 'Mehmet' THEN 1 END")
                ],
            )
        ],
    )
    red = LiteralRedactor()
    ch = chunk_mapping_ir(m, max_input_tokens=100000, redactor=red)
    assert "Mehmet" not in str(ch.chunks)


@pytest.mark.parametrize(
    ("url", "secret"),
    [
        ("https://svc:S3cretPw@llm.example.com/v1", "S3cretPw"),
        ("https://llm.example.com/v1?api_key=sk-zzzzzzzzzzzzzzzzzzzz", "sk-zzzz"),
        ("https://llm.example.com/v1#token=abc123", "abc123"),
    ],
)
def test_redact_url_removes_credentials(url: str, secret: str) -> None:
    assert secret not in redact_url(url)
    with pytest.raises(EgressBlockedError) as exc:
        validate_egress_url(url, allowed_hosts=["other.example.com"])
    assert secret not in str(exc.value)
    assert secret not in exc.value.diagnostic.message
