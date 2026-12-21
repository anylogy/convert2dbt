"""Fail-closed zero-egress endpoint guard for OpenAI-compatible LLM gateway calls (ODI-SEC-001)."""

from __future__ import annotations

import ipaddress
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from urllib.parse import urlparse

from odi2dbt.core.redaction import (
    OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV,
    format_leak_counts,
    operator_allows,
    prompt_leak_counts,
    redact_secrets,
    redact_url,
    scrub_credentials,
)
from odi2dbt.models.diagnostics import ConversionDiagnostic

__all__ = [
    "DEFAULT_ALLOWED_API_HOSTS",
    "EgressBlockedError",
    "allowlist_entry_problem",
    "check_prompt_for_leaks",
    "load_env_allowed_hosts",
    "parse_allowed_hosts",
    "redact_credentials_in_text",
    "redact_url",
    "sanitize_diagnostic_text",
    "validate_egress_url",
]

DEFAULT_ALLOWED_API_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1"})

_RFC1918_NETS: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network((bytes((10, 0, 0, 0)), 8)),
    ipaddress.IPv4Network((bytes((172, 16, 0, 0)), 12)),
    ipaddress.IPv4Network((bytes((192, 168, 0, 0)), 16)),
)
_IPV6_ULA_NET = ipaddress.IPv6Network("fc00::/7")
_HOST_LABEL_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")


class EgressBlockedError(PermissionError):
    """Raised when an LLM request targets a non-allowlisted or insecure endpoint (ODI-SEC-001)."""

    def __init__(self, diagnostic: ConversionDiagnostic) -> None:
        super().__init__(f"[{diagnostic.code}] {diagnostic.message}")
        self.diagnostic = diagnostic


def parse_allowed_hosts(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [part.strip() for part in re.split(r"[,;\s]+", raw) if part.strip()]


def load_env_allowed_hosts() -> list[str]:
    return parse_allowed_hosts(os.environ.get("LLM_ALLOWED_HOSTS"))


def _is_loopback(host: str) -> bool:
    h = host.strip().lower().strip("[]")
    if h == "localhost":
        return True
    try:
        ip = ipaddress.ip_address(h)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback


def _is_private_or_loopback_ip(host: str) -> bool:
    try:
        ip = ipaddress.ip_address(host.strip().strip("[]"))
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip.is_loopback:
        return True
    if ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
        return False
    if isinstance(ip, ipaddress.IPv4Address):
        return any(ip in net for net in _RFC1918_NETS)
    return ip in _IPV6_ULA_NET


def allowlist_entry_problem(entry: str) -> str | None:
    """Return reason an allowlist entry is unsafe, or None if it names exactly one valid host."""
    e = entry.strip().lower().rstrip(".")
    if not e:
        return "empty entry"
    if "*" in e or e.startswith("."):
        return "wildcards are not allowed; list each corporate gateway FQDN or private IP exactly"
    try:
        ip = ipaddress.ip_address(e.strip("[]"))
    except ValueError:
        ip = None
    if ip is not None:
        return (
            None
            if _is_private_or_loopback_ip(str(ip))
            else "only loopback, RFC-1918, or IPv6 ULA IP literals may be listed"
        )
    labels = e.split(".")
    if e != "localhost" and len(labels) < 2:
        return "bare hostnames are unsafe (DNS search-domain spoofing); use the full FQDN"
    if not all(_HOST_LABEL_RE.match(label) for label in labels):
        return "not a valid hostname"
    return None


def redact_credentials_in_text(text: str) -> str:
    """Scrub URL credentials and query tokens, connect-string and IDENTIFIED BY passwords,
    Teradata LOGON passwords, and key=value secrets from text."""
    return scrub_credentials(text)


def sanitize_diagnostic_text(text: str) -> str:
    """Scrub credentials, DSNs, and PII shapes from captured stderr or exception messages."""
    return redact_secrets(text)


def _blocked(source_artifact: str, message: str) -> EgressBlockedError:
    return EgressBlockedError(
        ConversionDiagnostic.from_code(
            "ODI-SEC-001", source_artifact=source_artifact, message=message
        )
    )


def validate_egress_url(
    base_url: str,
    *,
    allowed_hosts: Iterable[str] | None = None,
    allow_external_egress: bool = False,
    source_artifact: str = "llm-gateway",
) -> str:
    """Validate an LLM endpoint against the fail-closed air-gapped allowlist.

    - Permits http/https to loopback (localhost, 127.0.0.1, ::1).
    - Permits https (never plain http) to hosts listed verbatim in allowed_hosts or $LLM_ALLOWED_HOSTS.
    - Blocks credentials in URLs, link-local metadata IPs, wildcards, bare hostnames, and external SaaS hosts.
    - allow_external_egress=True skips the host check only when the operator set
      $LLM_ALLOW_EXTERNAL_EGRESS=1: a flag alone cannot turn the allowlist off.
    """
    url = (base_url or "").strip()
    shown = redact_url(url)
    if not url:
        raise _blocked(
            source_artifact,
            "Missing LLM base URL; set LLM_API_BASE_URL (e.g. https://llm-gateway.example.internal/v1).",
        )

    try:
        parsed = urlparse(url)
    except ValueError as exc:
        raise _blocked(
            source_artifact,
            f"Invalid LLM endpoint URL '{shown}': requires https with a valid hostname.",
        ) from exc
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise _blocked(
            source_artifact,
            f"Invalid LLM endpoint URL '{shown}': requires https with a valid hostname.",
        )

    if parsed.username is not None or parsed.password is not None:
        raise _blocked(
            source_artifact,
            f"Blocked LLM endpoint '{shown}': embedded credentials in URL are forbidden.",
        )

    host = parsed.hostname.lower().rstrip(".").strip("[]")
    if parsed.scheme != "https" and not _is_loopback(host):
        raise _blocked(
            source_artifact,
            f"Blocked plain-http LLM endpoint '{shown}': prompts and API keys must travel over HTTPS "
            "(plain HTTP is allowed only on loopback).",
        )

    if allow_external_egress:
        if not operator_allows(OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV):
            raise _blocked(
                source_artifact,
                f"Blocked LLM request to '{shown}': --allow-external-egress needs the operator "
                f"setting {OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV}=1 in the air-gap env file.",
            )
        return url

    entries = [*load_env_allowed_hosts(), *(allowed_hosts or [])]
    bad = [
        f"'{redact_url(e) if ('://' in e or '@' in e) else e}' ({why})"
        for e in entries
        if (why := allowlist_entry_problem(e))
    ]
    if bad:
        raise _blocked(
            source_artifact,
            "Unsafe LLM host allowlist entries: " + "; ".join(bad) + ".",
        )

    if _is_loopback(host):
        return url

    exact_allowed = {e.strip().lower().rstrip(".").strip("[]") for e in entries}
    if host in exact_allowed:
        return url

    raise _blocked(
        source_artifact,
        f"Blocked LLM request to non-allowlisted host '{host}' ({shown}). "
        "Add the exact gateway FQDN (for example llm-gateway.example.internal) to "
        "LLM_ALLOWED_HOSTS or --allowed-api-hosts.",
    )


def check_prompt_for_leaks(
    prompt: str | Sequence[Mapping[str, str]],
    *,
    enforce_redaction: bool = True,
    source_artifact: str = "llm-gateway",
    data_block_re: re.Pattern[str] | None = None,
) -> list[ConversionDiagnostic]:
    """Block an outbound prompt that still carries something the redactor would mask.

    `prompt` is one text or the chat messages. With `data_block_re`, each untrusted data block
    (group 1, a JSON payload) gets the full check and the operator prompt text around it the
    shape check; without it, every text gets the full check. The full check is exactly what
    LiteralRedactor masks: data literals, quoted comments, credential and PII shapes. With
    `enforce_redaction=False` (redaction turned off by the operator) only credential and PII
    shapes are checked: they never leave the host.
    """
    texts = [prompt] if isinstance(prompt, str) else [str(m.get("content", "")) for m in prompt]
    counts = prompt_leak_counts(texts, data_block_re, literals=enforce_redaction)
    if not counts:
        return []
    total = sum(counts.values())
    return [
        ConversionDiagnostic.from_code(
            "ODI-SEC-002",
            source_artifact=source_artifact,
            message=(
                f"Detected {total} unredacted sensitive literal(s) in the LLM prompt payload "
                f"({format_leak_counts(counts)}); the request is blocked (keep --redact-literals on)."
            ),
        )
    ]
