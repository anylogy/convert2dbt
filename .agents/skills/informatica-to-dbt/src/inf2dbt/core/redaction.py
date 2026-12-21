"""Reversible literal redaction for LLM prompts, and irreversible secret scrubbing for logs.

- `LiteralRedactor` masks, before a prompt leaves the host, every quoted literal that is data,
  every SQL comment that contains a quote, and every credential or PII shape. It restores the
  original text in the reply; in a generated dbt file each restored text is escaped with
  `escaping.jinja_text`, so dbt prints it and runs none of it.
- `unmasked_literal_counts` and `prompt_leak_counts` report what the redactor would still mask.
  They run the same scanner as the redactor, so the outbound leak check agrees with it.
- `scrub_credentials` and `redact_secrets` scrub text irreversibly for diagnostics, generated
  TODO comments, logs and the ledger.
- `operator_gate_problem` refuses the unsafe switches (`--no-redact-literals`,
  `--allow-external-egress`) unless the operator set the matching environment variable.

Standard library and `core/escaping.py` only. This file is identical in informatica-to-dbt
(inf2dbt/core/redaction.py) and odi-to-dbt (odi2dbt/core/redaction.py); keep the copies in step
(`make shared`).
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
from collections.abc import Callable, Iterable, Iterator
from typing import Any
from urllib.parse import urlparse

from .escaping import jinja_text

OPERATOR_ALLOW_UNREDACTED_ENV = "LLM_ALLOW_UNREDACTED_PROMPTS"
OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV = "LLM_ALLOW_EXTERNAL_EGRESS"
_TRUE_VALUES = frozenset({"1", "true", "yes"})


def operator_allows(env_name: str) -> bool:
    """True when the operator set `env_name` to 1, true or yes."""
    return os.environ.get(env_name, "").strip().lower() in _TRUE_VALUES


def operator_gate_problem(
    *, redact_literals: bool = True, allow_external_egress: bool = False
) -> str | None:
    """Why an unsafe switch is refused, or None when every requested switch is allowed."""
    problems: list[str] = []
    if not redact_literals and not operator_allows(OPERATOR_ALLOW_UNREDACTED_ENV):
        problems.append(
            f"--no-redact-literals needs the operator setting {OPERATOR_ALLOW_UNREDACTED_ENV}=1 "
            "in the air-gap env file"
        )
    if allow_external_egress and not operator_allows(OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV):
        problems.append(
            f"--allow-external-egress needs the operator setting "
            f"{OPERATOR_ALLOW_EXTERNAL_EGRESS_ENV}=1 in the air-gap env file"
        )
    if not problems:
        return None
    return (
        "; ".join(problems) + ". A command-line flag alone cannot turn off a security control; "
        "ask the operator, or remove the flag."
    )


_URL_IN_TEXT_RE = re.compile(r"\b[a-z][a-z0-9+.-]*://[^\s'\"<>)\]]+", re.IGNORECASE)


def redact_url(url: str) -> str:
    """Return a log-safe URL with userinfo, params, query string, and fragment removed."""
    raw = (url or "").strip()
    if not raw:
        return "<empty-url>"
    try:
        parsed = urlparse(raw)
    except ValueError:
        return "<unparseable-url>"
    if not parsed.scheme or not parsed.hostname:
        return "<invalid-url>"
    host = parsed.hostname
    if ":" in host:
        host = f"[{host}]"
    try:
        port = f":{parsed.port}" if parsed.port else ""
    except ValueError:
        port = ""
    redacted = f"{parsed.scheme}://{host}{port}{parsed.path}"
    if parsed.username is not None or parsed.password is not None:
        redacted = redacted.replace("://", "://<credentials-removed>@", 1)
    if parsed.params or parsed.query or parsed.fragment:
        redacted += "?<query-removed>"
    return redacted


def _redact_url_match(match: re.Match[str]) -> str:
    raw = match.group(0)
    trimmed = raw.rstrip(".,;:")
    suffix = raw[len(trimmed) :]
    return redact_url(trimmed) + suffix


def _digits(text: str) -> str:
    return re.sub(r"\D", "", text)


def _valid_tckn(text: str) -> bool:
    d = [int(c) for c in _digits(text)]
    if len(d) != 11 or d[0] == 0:
        return False
    d10 = ((sum(d[0:9:2]) * 7) - sum(d[1:8:2])) % 10
    return d10 == d[9] and sum(d[:10]) % 10 == d[10]


def _valid_luhn(text: str) -> bool:
    d = [int(c) for c in _digits(text)][::-1]
    if not 13 <= len(d) <= 19 or len(set(d)) == 1:
        return False
    total = sum(x if i % 2 == 0 else (x * 2 - 9 if x * 2 > 9 else x * 2) for i, x in enumerate(d))
    return total % 10 == 0


def _valid_iban(text: str) -> bool:
    raw = re.sub(r"[\s-]", "", text).upper()
    if not 15 <= len(raw) <= 34 or not raw[:2].isalpha() or not raw[2:4].isdigit():
        return False
    moved = raw[4:] + raw[:4]
    try:
        return int("".join(str(int(c, 36)) for c in moved)) % 97 == 1
    except ValueError:
        return False


def _valid_ipv4(text: str) -> bool:
    try:
        ipaddress.IPv4Address(text)
    except ValueError:
        return False
    return True


def _valid_ipv6(text: str) -> bool:
    if sum(c.isalnum() for c in text) < 2 or text.count(":") < 2:
        return False
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


_SECRET_VALUE = r"""(?:'(?:[^'\n]|'')*'|"[^"\n]*"|[^\s,;'"()]+)"""

_CREDENTIAL_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "url_credential",
        re.compile(
            r"\b[a-z][a-z0-9+.-]*+://(?:[^\s/@'\":]*+:)?(?P<secret>[^\s/@'\"]++)@[^\s,;'\")]++",
            re.IGNORECASE,
        ),
    ),
    (
        "connect_string",
        re.compile(
            r"(?<![/\w])[A-Za-z0-9_.$#-]+/(?P<secret>\"[^\"\n]*\"|[^/\s@'\"]+)@"
            r"(?:\(|(?://)?[A-Za-z0-9._-]+)"
        ),
    ),
    (
        "connect_string",
        re.compile(
            r"\b(?:sqlplus|conn|connect)\s+(?:-\w+\s+)*[A-Za-z0-9_.$#-]+/"
            r"(?P<secret>\"[^\"\n]*\"|[^\s@/;'\"]+)",
            re.IGNORECASE,
        ),
    ),
    (
        "identified_by",
        re.compile(
            r"\bIDENTIFIED\s+BY\s+(?:VALUES\s+)?(?P<secret>" + _SECRET_VALUE + r")"
            r"(?:\s+REPLACE\s+(?P<secret2>" + _SECRET_VALUE + r"))?",
            re.IGNORECASE,
        ),
    ),
    (
        "logon",
        re.compile(
            r"(?<![\w$])LOGON\s+(?:[^\s/;,]+/)?[^\s,;/]+\s*,\s*(?P<secret>" + _SECRET_VALUE + r")",
            re.IGNORECASE,
        ),
    ),
    (
        "credential",
        re.compile(
            r"\bUSER\s+[^\s,;]+\s+USING\s+(?P<secret>" + _SECRET_VALUE + r")", re.IGNORECASE
        ),
    ),
    (
        "credential",
        re.compile(
            r"\b\w*(?:password|passwd|pwd|secret|api[_-]?key|token|access[_-]?key)"
            r"\s*[=:]\s*(?P<secret>'(?:[^'\n]|'')+'|\"[^\"\n]+\"|[^\s,;'\")]+)",
            re.IGNORECASE,
        ),
    ),
    (
        "credential",
        re.compile(r"\bPASSWORD\s+(?P<secret>'(?:[^'\n]|'')*'|\"[^\"\n]*\")", re.IGNORECASE),
    ),
    (
        "api_key",
        re.compile(r"\b(?P<secret>sk-[A-Za-z0-9_-]{16,}|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{30,})\b"),
    ),
]

_PII_PATTERNS: list[tuple[str, re.Pattern[str], Callable[[str], bool] | None]] = [
    ("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"), None),
    (
        "iban",
        re.compile(r"\b[A-Z]{2}\d{2}(?:[ -]?[A-Z0-9]{4}){2,7}(?:[ -]?[A-Z0-9]{1,4})?\b"),
        _valid_iban,
    ),
    (
        "phone_tr",
        re.compile(
            r"(?<![\w+])(?:\+90|0090|0)?[ -]?\(?5\d{2}\)?[ -]?\d{3}[ -]?\d{2}[ -]?\d{2}(?![\w])"
        ),
        None,
    ),
    ("card", re.compile(r"(?<![\w.])\d(?:[ -]?\d){12,18}(?![\w.])"), _valid_luhn),
    ("tckn", re.compile(r"(?<![\w.])[1-9]\d{10}(?![\w.])"), _valid_tckn),
    ("ssn", re.compile(r"\b\d{3}[- ]\d{2}[- ]\d{4}\b"), None),
    ("ipv4", re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.])"), _valid_ipv4),
    (
        "ipv6",
        re.compile(r"(?<![\w:])[0-9a-f]{0,4}(?::[0-9a-f]{0,4}){2,7}(?![\w:])", re.IGNORECASE),
        _valid_ipv6,
    ),
    (
        "db_host",
        re.compile(
            r"\b[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
            r"(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+"
            r"\.(?:corp|internal|local|lan|bank|gov|com|net|org|tr)\b",
            re.IGNORECASE,
        ),
        None,
    ),
    ("pii_id", re.compile(r"(?<=')\d{9,11}(?=')"), None),
]

_SHAPES: list[tuple[str, re.Pattern[str], Callable[[str], bool] | None]] = [
    *((kind, pattern, None) for kind, pattern in _CREDENTIAL_PATTERNS),
    *_PII_PATTERNS,
]

SENSITIVE_KEY_RE = re.compile(
    r"(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?key|token|private[_-]?key)",
    re.IGNORECASE,
)

_ANY_TOKEN_RE = re.compile(r"__[A-Z]{2,10}_LIT_\d{3,}__")
_CHECK_TOKEN = "__CHK_LIT_000__"
_SCRUB_MARKERS = ("<redacted", "<credentials-removed>", "<query-removed>")

_Mask = Callable[[str, str], str]

_OPENER_RE = re.compile(r"'|\"|--|//|/\*|\{\{|\{%|\{#")
_QUOTE_RE = re.compile(r"['\"]")
_JINJA_CLOSERS = {"{{": "}}", "{%": "%}", "{#": "#}"}
_PLAIN_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")
_JINJA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#.]*$")
_FORMAT_MASK_TOKENS = tuple(
    "SYYYY YYYY RRRR YYY YY RR MONTH MON MM DDD DD DY DAY HH24 HH12 HH MI SSSSS SS "
    "FF FF1 FF2 FF3 FF4 FF5 FF6 FF7 FF8 FF9 AM PM WW IW TZH TZM TZR FM FX".split()
) + tuple("-/.:,; T")
_JINJA_FIRST_ARG_RE = re.compile(r"\b(?:ref|source|var)\s*\(\s*$")
_JINJA_SECOND_ARG_RE = re.compile(r"\b(?:ref|source)\s*\(\s*(['\"])[^'\"]*\1\s*,\s*$")
_JINJA_CONFIG_KW_RE = re.compile(r"\bconfig\s*\((?:[^()]|\([^()]*\))*?\b\w+\s*=\s*$")


def _quoted_end(text: str, start: int) -> int:
    quote = text[start]
    n = len(text)
    i = start + 1
    while True:
        j = text.find(quote, i)
        if j == -1:
            return n
        if j + 1 < n and text[j + 1] == quote:
            i = j + 2
            continue
        return j + 1


def _is_format_mask(body: str) -> bool:
    """True when body is only date format tokens, in time linear in its length.

    Tokens overlap (YY, YYY, YYYY), so a repeated regex group backtracks exponentially.
    """
    text = body.upper()
    if not body or not body.isascii():
        return False
    reachable = {0}
    for pos in range(len(text)):
        if pos in reachable:
            reachable.update(
                pos + len(token) for token in _FORMAT_MASK_TOKENS if text.startswith(token, pos)
            )
    return len(text) in reachable


def _harmless_single(inner: str) -> bool:
    body = inner.replace("''", "'").strip()
    if len(body) <= 1 or _ANY_TOKEN_RE.fullmatch(body):
        return True
    return _is_format_mask(body)


def _harmless_double(inner: str) -> bool:
    return not inner or bool(_PLAIN_IDENT_RE.match(inner) or _ANY_TOKEN_RE.fullmatch(inner))


def _mask_quoted(text: str, start: int, end: int, mask: _Mask, *, keep: bool) -> str:
    quote = text[start]
    closed = end - start >= 2 and text[end - 1] == quote
    inner = text[start + 1 : end - 1] if closed else text[start + 1 : end]
    if keep:
        return text[start:end]
    return quote + mask("quoted_literal", inner) + (quote if closed else "")


def _literal_is_harmless(quote: str, inner: str) -> bool:
    return _harmless_single(inner) if quote == "'" else _harmless_double(inner)


def _jinja_segment(segment: str, mask: _Mask) -> str:
    out: list[str] = []
    pos = 0
    while True:
        m = _QUOTE_RE.search(segment, pos)
        if m is None:
            out.append(segment[pos:])
            return "".join(out)
        start = m.start()
        end = _quoted_end(segment, start)
        out.append(segment[pos:start])
        quote = segment[start]
        closed = end - start >= 2 and segment[end - 1] == quote
        inner = segment[start + 1 : end - 1] if closed else segment[start + 1 : end]
        before = segment[:start]
        name_position = bool(
            _JINJA_FIRST_ARG_RE.search(before)
            or _JINJA_SECOND_ARG_RE.search(before)
            or _JINJA_CONFIG_KW_RE.search(before)
        )
        keep = (closed and name_position and bool(_JINJA_NAME_RE.match(inner))) or (
            _harmless_single(inner)
        )
        out.append(_mask_quoted(segment, start, end, mask, keep=keep))
        pos = end


def _mask_comment(opener: str, body: str, closer: str, mask: _Mask) -> str:
    if "'" in body or '"' in body:
        return opener + mask("comment", body) + closer
    return opener + body + closer


def _mask_literals(text: str, mask: _Mask) -> str:
    out: list[str] = []
    pos = 0
    n = len(text)
    while pos < n:
        m = _OPENER_RE.search(text, pos)
        if m is None:
            out.append(text[pos:])
            break
        start = m.start()
        out.append(text[pos:start])
        opener = m.group(0)
        if opener in ("'", '"'):
            end = _quoted_end(text, start)
            closed = end - start >= 2 and text[end - 1] == opener
            inner = text[start + 1 : end - 1] if closed else text[start + 1 : end]
            keep = _literal_is_harmless(opener, inner)
            out.append(_mask_quoted(text, start, end, mask, keep=keep))
        elif opener in ("--", "//"):
            nl = text.find("\n", start)
            end = n if nl == -1 else nl
            out.append(_mask_comment(opener, text[start + 2 : end], "", mask))
        elif opener in ("/*", "{#"):
            closer = "*/" if opener == "/*" else "#}"
            close = text.find(closer, start + 2)
            end = n if close == -1 else close + 2
            body_end = end if close == -1 else close
            out.append(
                _mask_comment(
                    opener, text[start + 2 : body_end], "" if close == -1 else closer, mask
                )
            )
        else:
            close = text.find(_JINJA_CLOSERS[opener], start + 2)
            end = n if close == -1 else close + 2
            out.append(_jinja_segment(text[start:end], mask))
        pos = end
    return "".join(out)


def _mask_shapes(text: str, mask: _Mask) -> str:
    out = text
    for kind, pattern, validator in _SHAPES:

        def _sub(
            m: re.Match[str],
            k: str = kind,
            v: Callable[[str], bool] | None = validator,
        ) -> str:
            value = m.group(0)
            if _ANY_TOKEN_RE.search(value) or (v is not None and not v(value.strip())):
                return value
            return mask(k, value)

        out = pattern.sub(_sub, out)
    return out


class LiteralRedactor:
    """Deterministic, reversible literal masker for prompts that leave the host.

    redact_text() masks every quoted SQL literal that is data (not a format mask, a
    one-character flag or a plain double-quoted identifier), every comment that contains a
    quote, and every credential or PII shape. Inside Jinja it keeps the names in ref(),
    source(), var() and config(key=...) readable and masks every other literal.
    restore_text() puts the original text back; restore_for_dbt() puts it back escaped for a
    generated dbt file.
    """

    def __init__(self, token_prefix: str) -> None:
        if not re.fullmatch(r"[A-Z]{2,10}", token_prefix):
            raise ValueError(f"token_prefix must be 2-10 capital letters, got {token_prefix!r}")
        self._prefix = token_prefix
        self._forward: dict[str, str] = {}
        self._reverse: dict[str, str] = {}

    def _token_for(self, raw: str) -> str:
        token = self._forward.get(raw)
        if token is None:
            token = f"__{self._prefix}_LIT_{len(self._forward) + 1:03d}__"
            self._forward[raw] = token
            self._reverse[token] = raw
        return token

    def _mask(self, _kind: str, raw: str) -> str:
        return self._token_for(raw)

    def redact_value(self, value: str) -> str:
        """Mask a whole value (a parameter or variable value); empty stays empty."""
        if not value or _ANY_TOKEN_RE.fullmatch(value):
            return value
        return self._token_for(value)

    def redact_text(self, text: str) -> str:
        """Mask every data literal and sensitive shape in text."""
        if not text:
            return text
        return _mask_shapes(_mask_literals(text, self._mask), self._mask)

    def redact_obj(self, obj: Any) -> Any:
        """Redact every string in nested dict/list data; values of secret keys are masked whole."""
        if isinstance(obj, str):
            return self.redact_text(obj)
        if isinstance(obj, list):
            return [self.redact_obj(v) for v in obj]
        if isinstance(obj, dict):
            out: dict[Any, Any] = {}
            for k, v in obj.items():
                if isinstance(k, str) and isinstance(v, str) and v and SENSITIVE_KEY_RE.search(k):
                    out[k] = self.redact_value(v)
                else:
                    out[k] = self.redact_obj(v)
            return out
        return obj

    def restore_text(self, text: str) -> str:
        """Put every issued token back to its original text."""
        return self._restore(text, lambda raw: raw)

    def restore_for_dbt(self, text: str) -> str:
        """Put every issued token back in a generated dbt file, escaped with `jinja_text`.

        dbt renders every SQL and YAML file as Jinja, and the original texts are export text:
        a restored `{{ ... }}` must print literally, not run.
        """
        return self._restore(text, jinja_text)

    def _restore(self, text: str, write: Callable[[str], str]) -> str:
        out = text
        for token in sorted(self._reverse, key=len, reverse=True):
            out = out.replace(token, write(self._reverse[token]))
        return out

    @property
    def mapping_count(self) -> int:
        return len(self._forward)


def _counting_mask(counts: dict[str, int]) -> _Mask:
    def _mask(kind: str, _raw: str) -> str:
        counts[kind] = counts.get(kind, 0) + 1
        return _CHECK_TOKEN

    return _mask


def sensitive_shape_counts(text: str) -> dict[str, int]:
    """{kind: count} of unmasked credential and PII shapes (values are never returned)."""
    counts: dict[str, int] = {}
    _mask_shapes(text or "", _counting_mask(counts))
    return counts


def unmasked_literal_counts(text: str) -> dict[str, int]:
    """{kind: count} of what LiteralRedactor.redact_text would mask in text.

    Counts the credential and PII shapes of the text as it is, plus every quoted literal and
    quoted comment the redactor masks (kinds `quoted_literal` and `comment`); a password in a
    literal counts as both. Empty exactly when redact_text would leave the text unchanged, so
    it is empty for any output of redact_text.
    """
    text = text or ""
    counts = sensitive_shape_counts(text)
    _mask_literals(text, _counting_mask(counts))
    return counts


def _merge(into: dict[str, int], more: dict[str, int]) -> None:
    for kind, count in more.items():
        into[kind] = into.get(kind, 0) + count


def _strings(obj: Any) -> Iterator[str]:
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, list):
        for v in obj:
            yield from _strings(v)
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _strings(v)


def prompt_leak_counts(
    texts: Iterable[str],
    data_block_re: re.Pattern[str] | None = None,
    *,
    literals: bool = True,
) -> dict[str, int]:
    """{kind: count} of unmasked sensitive text in outbound prompt messages.

    The full check is what LiteralRedactor.redact_text masks: data literals, quoted comments,
    credential and PII shapes. Without `data_block_re` every text gets the full check. With
    it, each untrusted data block it finds (group 1 is a JSON payload) gets the full check on
    every string in the payload, and the text outside the blocks (operator prompts) gets the
    shape check only. A block that is not valid JSON counts as `uninspectable_payload`. With
    `literals=False` (redaction turned off by the operator) only shapes are checked.
    """
    check = unmasked_literal_counts if literals else sensitive_shape_counts
    counts: dict[str, int] = {}
    for text in texts:
        if data_block_re is None:
            _merge(counts, check(text))
            continue
        pos = 0
        for m in data_block_re.finditer(text):
            _merge(counts, sensitive_shape_counts(text[pos : m.start()]))
            pos = m.end()
            try:
                payload = json.loads(m.group(1))
            except ValueError:
                _merge(counts, {"uninspectable_payload": 1})
                continue
            for s in _strings(payload):
                _merge(counts, check(s))
        _merge(counts, sensitive_shape_counts(text[pos:]))
    return counts


def format_leak_counts(counts: dict[str, int]) -> str:
    """'kind=n, kind=n' in a stable order (never the values)."""
    return ", ".join(f"{kind}={count}" for kind, count in sorted(counts.items()))


def _scrub_secret_groups(m: re.Match[str], replacement: str) -> str:
    raw = m.group(0)
    spans = sorted(
        (m.span(name)[0] - m.start(), m.span(name)[1] - m.start())
        for name, value in m.groupdict().items()
        if name.startswith("secret") and value is not None
    )
    out: list[str] = []
    pos = 0
    for start, end in spans:
        out.append(raw[pos:start])
        out.append(replacement)
        pos = end
    out.append(raw[pos:])
    return "".join(out)


def scrub_credentials(text: str) -> str:
    """Remove passwords, keys and URL credentials from text; keywords, users and hosts stay."""
    if not text:
        return text
    out = _URL_IN_TEXT_RE.sub(_redact_url_match, text)
    for kind, pattern in _CREDENTIAL_PATTERNS:
        replacement = "<credentials-removed>" if kind == "connect_string" else "<redacted>"

        def _sub(m: re.Match[str], r: str = replacement) -> str:
            if any(marker in m.group(0) for marker in _SCRUB_MARKERS):
                return m.group(0)
            return _scrub_secret_groups(m, r)

        out = pattern.sub(_sub, out)
    return out


def scrub_pii(text: str) -> str:
    """Replace PII shapes (not host names) with <redacted:kind>."""
    out = text
    for kind, pattern, validator in _PII_PATTERNS:
        if kind == "db_host":
            continue

        def _sub(
            m: re.Match[str],
            k: str = kind,
            v: Callable[[str], bool] | None = validator,
        ) -> str:
            value = m.group(0)
            if (
                _ANY_TOKEN_RE.search(value)
                or any(marker in value for marker in _SCRUB_MARKERS)
                or (v is not None and not v(value.strip()))
            ):
                return value
            return f"<redacted:{k}>"

        out = pattern.sub(_sub, out)
    return out


def redact_secrets(text: str) -> str:
    """Scrub credentials and PII shapes from text irreversibly (diagnostics, comments, logs)."""
    if not text:
        return text
    return scrub_pii(scrub_credentials(text))
