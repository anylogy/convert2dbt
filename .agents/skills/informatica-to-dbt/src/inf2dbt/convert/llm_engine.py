"""Air-gapped OpenAI-compatible LLM hybrid conversion engine with bounded auto-fix."""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from inf2dbt.analyze.graph import detect_stateful_local_variables
from inf2dbt.analyze.token_budget import chunk_mapping_ir
from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    escaped_jinja_diagnostics,
    is_safe_relative_path,
)
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.egress_guard import (
    EgressBlockedError,
    check_prompt_for_leaks,
    load_env_allowed_hosts,
    redact_url,
    sanitize_diagnostic_text,
    validate_api_endpoint,
)
from inf2dbt.core.redaction import OPERATOR_ALLOW_UNREDACTED_ENV, operator_allows
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.models.config import LlmGatewayConfig, ProjectConfig
from inf2dbt.models.diagnostics import (
    ConversionDiagnostic,
    ConversionResult,
    EmittedFile,
    ErrorSeverity,
)
from inf2dbt.models.ir import ComplexityAssessment, MappingIR
from inf2dbt.models.proposal import HierarchyProposal
from inf2dbt.validate.jinja_allowlist import defined_macro_names, find_forbidden_constructs


def _resolve_prompts_dir() -> Path:
    repo_dir = Path(__file__).resolve().parents[3] / "assets" / "prompts"
    if repo_dir.is_dir():
        return repo_dir
    pkg_dir = Path(__file__).resolve().parents[1] / "_assets" / "prompts"
    if pkg_dir.is_dir():
        return pkg_dir
    return repo_dir


_PROMPTS_DIR = _resolve_prompts_dir()
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)


@dataclass
class LlmResponse:
    content: str
    input_tokens: int = 0
    output_tokens: int = 0


@dataclass
class HybridRunMetrics:
    attempts_used: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    latency_ms: int = 0
    prompt_version: str = "1.0"


LlmCaller = Callable[[list[dict[str, str]], str], LlmResponse]
DbtValidator = Callable[[list[EmittedFile]], list[ConversionDiagnostic]]

_FIXABLE_VALIDATION_CODES = frozenset(
    {"INF-VAL-001", "INF-VAL-002", "INF-VAL-003", "INF-VAL-004", "INF-VAL-005"}
)
_TRANSIENT_REPLY_ERROR_CODES = frozenset({"INF-VAL-003", "INF-SEC-003"})


def _build_fix_messages(
    fix_pack: dict[str, Any],
    *,
    current_files: list[EmittedFile],
    error_diags: list[ConversionDiagnostic],
    budget: Any,
    cfg: LlmGatewayConfig,
    target_dialect: str,
    schema_freeze: bool,
    attempt: int,
) -> list[dict[str, str]]:
    fix_payload = json.dumps(
        {
            "failing_files": [
                {
                    "relative_path": str(f.relative_path),
                    "file_kind": f.file_kind,
                    "content": (
                        budget.redactor.redact_text(f.content)
                        if cfg.redact_literals
                        else f.content
                    ),
                }
                for f in current_files
            ],
            "diagnostics": [
                {
                    "code": d.code,
                    "severity": d.severity.value,
                    "target_path": str(d.target_path) if d.target_path else None,
                    "message": (
                        budget.redactor.redact_text(d.message)
                        if cfg.redact_literals
                        else d.message
                    ),
                }
                for d in error_diags
            ],
            "pruned_ir": (
                _sanitize_ir_for_prompt(budget.chunks[0].pruned_ir) if budget.chunks else {}
            ),
        },
        indent=2,
        ensure_ascii=False,
    )
    return _assemble_messages(
        fix_pack,
        system_vars={
            "target_dialect": target_dialect,
            "schema_freeze": str(schema_freeze).lower(),
            "attempt": attempt,
            "max_fix_attempts": cfg.max_fix_attempts,
        },
        user_payload=fix_payload,
    )


def fixable_validation_errors(
    diagnostics: Iterable[ConversionDiagnostic],
    files: list[EmittedFile],
) -> list[ConversionDiagnostic]:
    """Return ERROR diagnostics that an LLM SQL repair attempt on `files` can actually resolve."""
    own_paths = {f.relative_path.as_posix() for f in files}
    own_stems = {f.relative_path.stem.lower() for f in files}
    out: list[ConversionDiagnostic] = []
    for d in diagnostics:
        if d.severity != ErrorSeverity.ERROR or d.code not in _FIXABLE_VALIDATION_CODES:
            continue
        if d.target_path is None:
            out.append(d)
            continue
        norm = Path(d.target_path).as_posix()
        if norm in own_paths or Path(d.target_path).stem.lower() in own_stems:
            out.append(d)
    return out


def load_prompt_pack(filename: str) -> dict[str, Any]:
    """Load a versioned Switch-style YAML prompt pack from assets/prompts/."""
    path = _PROMPTS_DIR / filename
    if not path.is_file():
        raise FileNotFoundError(f"Prompt pack not found: {path}")
    return load_yaml_strict(path) or {}


def _extract_json_payload(raw_text: str) -> dict[str, Any]:
    """Parse JSON ConversionPayload from raw LLM text or fenced markdown JSON block."""
    text = raw_text.strip()
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    fence_match = _JSON_FENCE_RE.search(text)
    if fence_match:
        parsed = json.loads(fence_match.group(1))
        if isinstance(parsed, dict):
            return parsed

    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        parsed = json.loads(text[start : end + 1])
        if isinstance(parsed, dict):
            return parsed

    raise ValueError(f"LLM response did not contain a valid JSON object: {text[:200]}")


def resolve_ca_bundle(explicit_ca_bundle: str | None = None) -> str | None:
    """Resolve internal CA bundle path from explicit arg or TLS env vars."""
    for candidate in (
        explicit_ca_bundle,
        os.environ.get("LLM_CA_BUNDLE"),
        os.environ.get("SSL_CERT_FILE"),
        os.environ.get("REQUESTS_CA_BUNDLE"),
    ):
        if candidate and candidate.strip():
            return candidate.strip()
    return None


def _make_request_guard(
    base_url: str,
    *,
    allowed_api_hosts: list[str] | None,
    allow_external_egress: bool,
) -> Callable[[Any], None]:
    """Build an httpx request hook that re-validates every outbound request URL."""
    from urllib.parse import urlparse

    base = urlparse(base_url)
    base_origin = (base.scheme, (base.hostname or "").lower(), base.port)

    def _guard(request: Any) -> None:
        url = str(request.url)
        validate_api_endpoint(
            url,
            allowed_api_hosts=allowed_api_hosts,
            allow_external_egress=allow_external_egress,
        )
        parsed = urlparse(url)
        origin = (parsed.scheme, (parsed.hostname or "").lower(), parsed.port)
        if not allow_external_egress and origin != base_origin:
            raise EgressBlockedError(
                ConversionDiagnostic.from_code(
                    "INF-SEC-001",
                    source_artifact="llm-gateway",
                    message=(
                        f"Blocked LLM request to '{redact_url(url)}': origin differs from the "
                        f"configured endpoint '{redact_url(base_url)}'."
                    ),
                )
            )

    return _guard


def _build_openai_caller(
    base_url: str,
    api_key: str,
    *,
    ca_bundle: str | None = None,
    timeout_seconds: float = 120.0,
    allowed_api_hosts: list[str] | None = None,
    allow_external_egress: bool = False,
) -> LlmCaller:
    import ssl

    from openai import DefaultHttpxClient, OpenAI

    verify: ssl.SSLContext | bool = (
        ssl.create_default_context(cafile=ca_bundle) if ca_bundle else True
    )
    http_client = DefaultHttpxClient(
        verify=verify,
        timeout=timeout_seconds,
        follow_redirects=False,
        trust_env=False,
        event_hooks={
            "request": [
                _make_request_guard(
                    base_url,
                    allowed_api_hosts=allowed_api_hosts,
                    allow_external_egress=allow_external_egress,
                )
            ]
        },
    )
    client = OpenAI(
        base_url=base_url,
        api_key=api_key or "llm-gateway-key",
        http_client=http_client,
        max_retries=0,
    )

    def _call(messages: list[dict[str, str]], model: str) -> LlmResponse:
        resp = client.chat.completions.create(
            model=model,
            messages=messages,
            temperature=0.0,
        )
        text = resp.choices[0].message.content or ""
        usage = resp.usage
        return LlmResponse(
            content=text,
            input_tokens=getattr(usage, "prompt_tokens", 0) or 0,
            output_tokens=getattr(usage, "completion_tokens", 0) or 0,
        )

    return _call


def _call_gateway(
    caller: LlmCaller,
    messages: list[dict[str, str]],
    model: str,
    artifact_id: str,
) -> LlmResponse | ConversionDiagnostic:
    """Send one request. A failed call returns an INF-SEC-004 diagnostic instead of raising.

    An EgressBlockedError still raises: a blocked endpoint stops the run (INF-SEC-001).
    The diagnostic names only the exception type, never the URL or the reply.
    """
    try:
        return caller(messages, model)
    except EgressBlockedError:
        raise
    except Exception as exc:
        return ConversionDiagnostic.from_code(
            "INF-SEC-004",
            source_artifact=artifact_id,
            message=(
                f"LLM gateway request failed ({type(exc).__name__}); deterministic draft or "
                "last accepted files kept."
            ),
        )


def _format_proposal_summary(proposal: HierarchyProposal, mapping_name: str) -> str:
    relevant = [m for m in proposal.models if m.source_mapping == mapping_name]
    if not relevant:
        relevant = list(proposal.models)
    lines = [
        f"- {m.layer}: {m.model_name} ({m.materialization}) -> {m.relative_path}" for m in relevant
    ]
    return "\n".join(lines) if lines else "(no pre-planned models)"


def _assemble_messages(
    prompt_pack: dict[str, Any],
    *,
    system_vars: dict[str, Any],
    user_payload: str,
) -> list[dict[str, str]]:
    sys_msg = str(prompt_pack.get("system_message", "")).format(**system_vars)
    messages: list[dict[str, str]] = [{"role": "system", "content": sys_msg}]
    for shot in prompt_pack.get("few_shots", []):
        messages.append(
            {
                "role": str(shot["role"]),
                "content": str(shot["content"]).format(**system_vars),
            }
        )
    messages.append({"role": "user", "content": _wrap_untrusted(user_payload)})
    return messages


_ALLOWED_LLM_PREFIXES: tuple[str, ...] = ("models/", "snapshots/", "macros/", "tests/")
_ALLOWED_LLM_SUFFIXES: tuple[str, ...] = (".sql", ".yml", ".yaml", ".md")
_FORBIDDEN_LLM_CONTENT_RE = re.compile(
    r"run_query\s*\(|\bstatement\s*\(|\{%-?\s*call\b|\bpre[_-]hook\b|\bpost[_-]hook\b"
    r"|on-run-(?:start|end)|\benv_var\s*\(|\badapter\s*\.\s*execute|\bmodules\s*\."
    r"|\b(?:drop|truncate|alter|grant|revoke)\s+(?:table|schema|view|database|user|role)\b"
    r"|\bdelete\s+from\b|\binsert\s+into\b",
    re.IGNORECASE,
)
_DROPPED_IR_KEYS = frozenset({"description", "business_name", "comments"})
_UNTRUSTED_OPEN = "<ir_data>"
_UNTRUSTED_CLOSE = "</ir_data>"
_UNTRUSTED_BLOCK_RE = re.compile(r"<ir_data>\n(.*?)\n</ir_data>", re.DOTALL)


def _wrap_untrusted(payload: str) -> str:
    """Wrap repository-derived payload in delimiters the system prompt marks as data."""
    safe = payload.replace("<ir_data", "<\\u0069r_data").replace("</ir_data", "<\\/ir_data")
    return f"{_UNTRUSTED_OPEN}\n{safe}\n{_UNTRUSTED_CLOSE}"


def _strip_sql_comments(text: str) -> str:
    """Remove -- and /* */ comments outside single-quoted literals before prompt serialization."""
    out: list[str] = []
    i = 0
    n = len(text)
    in_single = False
    while i < n:
        ch = text[i]
        if in_single:
            out.append(ch)
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    out.append("'")
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if ch == "'":
            in_single = True
            out.append(ch)
            i += 1
        elif ch == "-" and i + 1 < n and text[i + 1] == "-":
            while i < n and text[i] != "\n":
                i += 1
        elif ch == "/" and i + 1 < n and text[i + 1] == "*":
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                i += 1
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out).strip()


def _sanitize_ir_for_prompt(obj: Any) -> Any:
    """Drop free-text fields and strip SQL/expression comments before an IR leaves the host."""
    if isinstance(obj, dict):
        return {
            k: _sanitize_ir_for_prompt(v)
            for k, v in obj.items()
            if str(k).lower() not in _DROPPED_IR_KEYS
        }
    if isinstance(obj, list):
        return [_sanitize_ir_for_prompt(v) for v in obj]
    if isinstance(obj, str) and ("--" in obj or "/*" in obj):
        return _strip_sql_comments(obj)
    return obj


def _outbound_leaks(
    messages: list[dict[str, str]],
    *,
    enforce_redaction: bool,
    source_artifact: str,
) -> list[ConversionDiagnostic]:
    """Run the literal-leak check on every message that will leave the host.

    Redaction can be off only when the operator set $LLM_ALLOW_UNREDACTED_PROMPTS=1 (the CLI
    refuses the flag otherwise); without it nothing is sent.
    """
    if not enforce_redaction and not operator_allows(OPERATOR_ALLOW_UNREDACTED_ENV):
        return [
            ConversionDiagnostic.from_code(
                "INF-SEC-002",
                source_artifact=source_artifact,
                message=(
                    "Literal redaction is off, but the operator did not set "
                    f"{OPERATOR_ALLOW_UNREDACTED_ENV}=1; no request was sent."
                ),
            )
        ]
    return check_prompt_for_leaks(
        messages,
        enforce_redaction=enforce_redaction,
        source_artifact=source_artifact,
        data_block_re=_UNTRUSTED_BLOCK_RE,
    )


def _defines_macros(rel_str: str) -> bool:
    return rel_str.startswith("macros/") or rel_str.startswith("tests/generic/")


def _macros_defined_in(files: Iterable[tuple[str, str]]) -> frozenset[str]:
    """Names of the macros that (relative path, content) pairs under macros/ define."""
    return frozenset().union(
        *(defined_macro_names(body) for rel_str, body in files if _defines_macros(rel_str))
    )


def _reject_llm_file(
    rel: Path, content: str, local_macros: frozenset[str] = frozenset()
) -> str | None:
    """Return a reason if an LLM-proposed file must not be written, else None."""
    rel_str = rel.as_posix()
    if not is_safe_relative_path(rel):
        return "path is absolute or contains '..'"
    if not rel_str.startswith(_ALLOWED_LLM_PREFIXES):
        return f"path is outside {', '.join(_ALLOWED_LLM_PREFIXES)}"
    if not rel_str.lower().endswith(_ALLOWED_LLM_SUFFIXES):
        return f"file type is not one of {', '.join(_ALLOWED_LLM_SUFFIXES)}"
    match = _FORBIDDEN_LLM_CONTENT_RE.search(content)
    if match:
        return f"content uses a forbidden side-effect construct '{match.group(0)}'"
    if not rel_str.lower().endswith(".md"):
        labels = find_forbidden_constructs(
            content,
            allow_macro_definitions=_defines_macros(rel_str),
            local_macros=local_macros,
        )
        if labels:
            return f"content uses Jinja outside the allowlist: {', '.join(labels[:5])}"
    return None



def _new_escaped_jinja_diagnostics(
    files: list[EmittedFile],
    known: list[ConversionDiagnostic],
    mapping_ir: MappingIR,
) -> list[ConversionDiagnostic]:
    """INF-SEC-005 for final files with escaped export Jinja, once per file (see dbt_emitter)."""
    seen = {(d.code, d.target_path) for d in known}
    return [
        d
        for d in escaped_jinja_diagnostics(files, source_artifact=mapping_ir.artifact_id)
        if (d.code, d.target_path) not in seen
    ]

class HybridLlmEngine:
    """Air-gapped hybrid conversion engine targeting an OpenAI-compatible LLM gateway."""

    def __init__(
        self,
        *,
        llm_config: LlmGatewayConfig | None = None,
        api_key: str | None = None,
        llm_caller: LlmCaller | None = None,
        custom_guidelines: str = "",
        dbt_validator: DbtValidator | None = None,
    ) -> None:
        self._llm_override = llm_config
        self._api_key = api_key
        self._llm_caller = llm_caller
        self._custom_guidelines = custom_guidelines
        self._dbt_validator = dbt_validator
        self.last_metrics: HybridRunMetrics = HybridRunMetrics()

    @property
    def name(self) -> str:
        return "hybrid-llm"

    def supports(
        self,
        mapping_ir: MappingIR,
        assessment: ComplexityAssessment,
    ) -> bool:
        return assessment.route in ("HYBRID_LLM", "DETERMINISTIC")

    def _effective_config(self, project_config: ProjectConfig) -> LlmGatewayConfig:
        cfg = self._llm_override or project_config.llm
        updates: dict[str, Any] = {}
        if self._llm_override is None:
            env_url = os.environ.get("LLM_API_BASE_URL")
            if env_url:
                updates["base_url"] = env_url
            env_model = os.environ.get("LLM_MODEL")
            if env_model and cfg.model == "Qwen3-Coder":
                updates["model"] = env_model
            env_timeout = os.environ.get("LLM_TIMEOUT_SECONDS")
            if env_timeout:
                try:
                    updates["timeout_seconds"] = float(env_timeout)
                except ValueError:
                    pass
        env_hosts = load_env_allowed_hosts()
        if env_hosts:
            merged_hosts = list(dict.fromkeys([*cfg.allowed_api_hosts, *env_hosts]))
            updates["allowed_api_hosts"] = merged_hosts
        ca = resolve_ca_bundle(cfg.ca_bundle)
        if ca and ca != cfg.ca_bundle:
            updates["ca_bundle"] = ca
        return cfg.model_copy(update=updates) if updates else cfg

    def convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: ProjectConfig,
    ) -> ConversionResult:
        """Convert MappingIR via an OpenAI-compatible LLM gateway with zero-egress guard."""
        start_ts = time.monotonic()
        cfg = self._effective_config(project_config)

        validated_url = validate_api_endpoint(
            cfg.base_url,
            allowed_api_hosts=cfg.allowed_api_hosts,
            allow_external_egress=cfg.allow_external_egress,
            source_artifact=mapping_ir.artifact_id,
        )

        budget = chunk_mapping_ir(
            mapping_ir,
            max_input_tokens=cfg.max_input_tokens,
            redact_literals=cfg.redact_literals,
        )
        diagnostics: list[ConversionDiagnostic] = list(budget.diagnostics)

        has_stateful = bool(detect_stateful_local_variables(mapping_ir))
        prompt_file = "refactor_stateful_vars.yml" if has_stateful else "convert_hybrid.yml"
        convert_pack = load_prompt_pack(prompt_file)
        fix_pack = load_prompt_pack("fix_dbt_errors.yml")

        api_key = self._api_key or os.environ.get("LLM_API_KEY", "")
        caller = self._llm_caller or _build_openai_caller(
            validated_url,
            api_key,
            ca_bundle=cfg.ca_bundle,
            timeout_seconds=cfg.timeout_seconds,
            allowed_api_hosts=list(cfg.allowed_api_hosts),
            allow_external_egress=cfg.allow_external_egress,
        )

        proposal_summary = _format_proposal_summary(proposal, mapping_ir.mapping_name)
        total_in = 0
        total_out = 0
        attempts_used = 1
        emitted_by_path: dict[Path, EmittedFile] = {}

        def _blocked(leaks: list[ConversionDiagnostic], attempts: int) -> ConversionResult:
            diagnostics.extend(leaks)
            self.last_metrics = HybridRunMetrics(
                attempts_used=attempts,
                input_tokens=total_in,
                output_tokens=total_out,
                latency_ms=int((time.monotonic() - start_ts) * 1000),
                prompt_version=str(convert_pack.get("prompt_version", "1.0")),
            )
            return ConversionResult(
                artifact_id=mapping_ir.artifact_id,
                engine_name=self.name,
                files=[],
                diagnostics=diagnostics,
                status="FAILED",
            )

        for chunk in budget.chunks:
            user_prompt = json.dumps(
                {
                    "chunk_id": chunk.chunk_id,
                    "upstream_contracts": _sanitize_ir_for_prompt(chunk.upstream_contracts),
                    "pruned_ir": _sanitize_ir_for_prompt(chunk.pruned_ir),
                },
                indent=2,
                ensure_ascii=False,
            )
            messages = _assemble_messages(
                convert_pack,
                system_vars={
                    "target_dialect": target_dialect,
                    "proposal_summary": proposal_summary,
                    "schema_freeze": str(project_config.schema_freeze).lower(),
                    "project_custom_guidelines": self._custom_guidelines,
                },
                user_payload=user_prompt,
            )
            leak_diags = _outbound_leaks(
                messages,
                enforce_redaction=cfg.redact_literals,
                source_artifact=mapping_ir.artifact_id,
            )
            if leak_diags:
                return _blocked(leak_diags, attempts=0)
            resp = _call_gateway(caller, messages, cfg.model, mapping_ir.artifact_id)
            if isinstance(resp, ConversionDiagnostic):
                return self._deterministic_draft(
                    mapping_ir,
                    proposal,
                    target_dialect,
                    project_config,
                    extra=[*diagnostics, resp],
                    metrics=HybridRunMetrics(
                        attempts_used=1,
                        input_tokens=total_in,
                        output_tokens=total_out,
                        latency_ms=int((time.monotonic() - start_ts) * 1000),
                        prompt_version=str(convert_pack.get("prompt_version", "1.0")),
                    ),
                )
            total_in += resp.input_tokens
            total_out += resp.output_tokens

            chunk_files, chunk_diags = self._parse_and_restore(
                resp.content,
                mapping_ir=mapping_ir,
                proposal=proposal,
                redactor_restore=budget.redactor.restore_for_dbt,
                known_macros=_macros_defined_in(
                    (ef.relative_path.as_posix(), ef.content) for ef in emitted_by_path.values()
                ),
            )
            diagnostics.extend(chunk_diags)
            for ef in chunk_files:
                emitted_by_path[ef.relative_path] = ef

        current_files = list(emitted_by_path.values())

        def _evaluate(
            files_to_check: list[EmittedFile],
        ) -> tuple[Any, list[ConversionDiagnostic], list[ConversionDiagnostic]]:
            from inf2dbt.validate.static_validator import validate_emitted_files

            val = validate_emitted_files(
                files_to_check,
                target_dialect=target_dialect,
                mappings=[mapping_ir],
                schema_freeze=project_config.schema_freeze,
                datatype_overrides=project_config.overrides.datatype_overrides or None,
            )
            fixable = fixable_validation_errors(val.diagnostics, files_to_check)
            dbt_diags: list[ConversionDiagnostic] = []
            if val.passed and files_to_check and self._dbt_validator is not None:
                dbt_diags = list(self._dbt_validator(files_to_check))
                fixable = fixable_validation_errors(dbt_diags, files_to_check)
            return val, dbt_diags, fixable

        validation, dbt_diags, error_diags = _evaluate(current_files)
        fix_attempt = 0
        while error_diags and fix_attempt < cfg.max_fix_attempts:
            fix_attempt += 1
            attempts_used += 1
            fix_messages = _build_fix_messages(
                fix_pack,
                current_files=current_files,
                error_diags=error_diags,
                budget=budget,
                cfg=cfg,
                target_dialect=target_dialect,
                schema_freeze=project_config.schema_freeze,
                attempt=fix_attempt,
            )
            fix_leaks = _outbound_leaks(
                fix_messages,
                enforce_redaction=cfg.redact_literals,
                source_artifact=mapping_ir.artifact_id,
            )
            if fix_leaks:
                return _blocked(fix_leaks, attempts=attempts_used)
            resp = _call_gateway(caller, fix_messages, cfg.model, mapping_ir.artifact_id)
            if isinstance(resp, ConversionDiagnostic):
                diagnostics.append(resp)
                break
            total_in += resp.input_tokens
            total_out += resp.output_tokens

            fixed_files, fix_diags = self._parse_and_restore(
                resp.content,
                mapping_ir=mapping_ir,
                proposal=proposal,
                redactor_restore=budget.redactor.restore_for_dbt,
                known_macros=_macros_defined_in(
                    (ef.relative_path.as_posix(), ef.content) for ef in emitted_by_path.values()
                ),
            )
            diagnostics.extend(fix_diags)
            for ef in fixed_files:
                emitted_by_path[ef.relative_path] = ef
            current_files = list(emitted_by_path.values())

            validation, dbt_diags, error_diags = _evaluate(current_files)

        all_passed = (
            validation.passed
            and bool(current_files)
            and not any(d.severity == ErrorSeverity.ERROR for d in dbt_diags)
        )
        if all_passed:
            diagnostics = [
                d
                for d in diagnostics
                if not (
                    d.severity == ErrorSeverity.ERROR and d.code in _TRANSIENT_REPLY_ERROR_CODES
                )
            ]
        diagnostics.extend(validation.diagnostics)
        diagnostics.extend(dbt_diags)

        self.last_metrics = HybridRunMetrics(
            attempts_used=attempts_used,
            input_tokens=total_in,
            output_tokens=total_out,
            latency_ms=int((time.monotonic() - start_ts) * 1000),
            prompt_version=str(convert_pack.get("prompt_version", "1.1")),
        )

        diagnostics.extend(_new_escaped_jinja_diagnostics(current_files, diagnostics, mapping_ir))
        has_open_error = any(d.severity == ErrorSeverity.ERROR for d in diagnostics)
        if all_passed and not has_open_error:
            status = "CONVERTED"
        elif current_files:
            status = "PARTIAL"
        else:
            status = "FAILED"

        return ConversionResult(
            artifact_id=mapping_ir.artifact_id,
            engine_name=self.name,
            files=current_files,
            diagnostics=diagnostics,
            status=status,
        )

    def fix_files(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        current_files: list[EmittedFile],
        validation_errors: list[ConversionDiagnostic],
        *,
        target_dialect: str,
        project_config: ProjectConfig,
        attempt: int = 1,
    ) -> ConversionResult:
        """Run one bounded repair attempt for post-emit errors (such as dbt compile failures)."""
        start_ts = time.monotonic()
        cfg = self._effective_config(project_config)
        validated_url = validate_api_endpoint(
            cfg.base_url,
            allowed_api_hosts=cfg.allowed_api_hosts,
            allow_external_egress=cfg.allow_external_egress,
            source_artifact=mapping_ir.artifact_id,
        )
        budget = chunk_mapping_ir(
            mapping_ir,
            max_input_tokens=cfg.max_input_tokens,
            redact_literals=cfg.redact_literals,
        )
        fix_pack = load_prompt_pack("fix_dbt_errors.yml")
        api_key = self._api_key or os.environ.get("LLM_API_KEY", "")
        caller = self._llm_caller or _build_openai_caller(
            validated_url,
            api_key,
            ca_bundle=cfg.ca_bundle,
            timeout_seconds=cfg.timeout_seconds,
            allowed_api_hosts=list(cfg.allowed_api_hosts),
            allow_external_egress=cfg.allow_external_egress,
        )
        fixable = fixable_validation_errors(validation_errors, current_files)
        if not fixable:
            return ConversionResult(
                artifact_id=mapping_ir.artifact_id,
                engine_name=self.name,
                files=list(current_files),
                diagnostics=list(validation_errors),
                status="PARTIAL" if current_files else "FAILED",
            )
        fix_messages = _build_fix_messages(
            fix_pack,
            current_files=current_files,
            error_diags=fixable,
            budget=budget,
            cfg=cfg,
            target_dialect=target_dialect,
            schema_freeze=project_config.schema_freeze,
            attempt=attempt,
        )
        fix_leaks = _outbound_leaks(
            fix_messages,
            enforce_redaction=cfg.redact_literals,
            source_artifact=mapping_ir.artifact_id,
        )
        if fix_leaks:
            return ConversionResult(
                artifact_id=mapping_ir.artifact_id,
                engine_name=self.name,
                files=list(current_files),
                diagnostics=fix_leaks,
                status="FAILED",
            )
        resp = _call_gateway(caller, fix_messages, cfg.model, mapping_ir.artifact_id)
        if isinstance(resp, ConversionDiagnostic):
            return ConversionResult(
                artifact_id=mapping_ir.artifact_id,
                engine_name=self.name,
                files=list(current_files),
                diagnostics=[resp, *fixable],
                status="PARTIAL" if current_files else "FAILED",
            )
        emitted_by_path = {ef.relative_path: ef for ef in current_files}
        fixed_files, fix_diags = self._parse_and_restore(
            resp.content,
            mapping_ir=mapping_ir,
            proposal=proposal,
            redactor_restore=budget.redactor.restore_for_dbt,
            known_macros=_macros_defined_in(
                (ef.relative_path.as_posix(), ef.content) for ef in current_files
            ),
        )
        for ef in fixed_files:
            emitted_by_path[ef.relative_path] = ef
        updated_files = list(emitted_by_path.values())
        from inf2dbt.validate.static_validator import validate_emitted_files

        val = validate_emitted_files(
            updated_files,
            target_dialect=target_dialect,
            mappings=[mapping_ir],
            schema_freeze=project_config.schema_freeze,
            datatype_overrides=project_config.overrides.datatype_overrides or None,
        )
        self.last_metrics = HybridRunMetrics(
            attempts_used=attempt,
            input_tokens=resp.input_tokens,
            output_tokens=resp.output_tokens,
            latency_ms=int((time.monotonic() - start_ts) * 1000),
            prompt_version=str(fix_pack.get("prompt_version", "1.1")),
        )
        all_diags = [*fix_diags, *val.diagnostics]
        all_diags.extend(_new_escaped_jinja_diagnostics(updated_files, all_diags, mapping_ir))
        has_err = any(d.severity == ErrorSeverity.ERROR for d in all_diags)
        return ConversionResult(
            artifact_id=mapping_ir.artifact_id,
            engine_name=self.name,
            files=updated_files,
            diagnostics=all_diags,
            status="CONVERTED" if (val.passed and not has_err and updated_files) else "PARTIAL",
        )

    def _deterministic_draft(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: ProjectConfig,
        *,
        extra: list[ConversionDiagnostic],
        metrics: HybridRunMetrics,
    ) -> ConversionResult:
        """The deterministic conversion, kept when the gateway call fails (as odi2dbt does).

        It is never CONVERTED: the mapping was routed to the LLM, so a person reviews it.
        """
        self.last_metrics = metrics
        draft = DeterministicConversionEngine().convert(
            mapping_ir, proposal, target_dialect, project_config
        )
        return ConversionResult(
            artifact_id=mapping_ir.artifact_id,
            engine_name=self.name,
            files=draft.files,
            diagnostics=[*extra, *draft.diagnostics],
            status="PARTIAL" if draft.files else "FAILED",
        )

    def _parse_and_restore(
        self,
        raw_content: str,
        *,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        redactor_restore: Callable[[str], str],
        known_macros: frozenset[str] = frozenset(),
    ) -> tuple[list[EmittedFile], list[ConversionDiagnostic]]:
        diags: list[ConversionDiagnostic] = []
        files: list[EmittedFile] = []
        try:
            payload = _extract_json_payload(raw_content)
        except Exception as exc:
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-VAL-003",
                    source_artifact=mapping_ir.artifact_id,
                    message=(
                        "Invalid JSON payload returned by LLM gateway: "
                        f"{sanitize_diagnostic_text(str(exc))}"
                    ),
                )
            )
            return files, diags

        restored = [
            (
                item,
                Path(str(item.get("relative_path", ""))),
                redactor_restore(str(item.get("content", ""))),
            )
            for item in payload.get("files", [])
        ]
        local_macros = known_macros | _macros_defined_in(
            (rel.as_posix(), body) for _item, rel, body in restored
        )
        for item, rel, restored_body in restored:
            reason = _reject_llm_file(rel, restored_body, local_macros)
            if reason is not None:
                diags.append(
                    ConversionDiagnostic.from_code(
                        "INF-SEC-003",
                        source_artifact=mapping_ir.artifact_id,
                        target_path=rel,
                        message=f"Rejected LLM-proposed file '{rel}': {reason}.",
                    )
                )
                continue
            kind = str(item.get("file_kind", "sql_model"))
            content = attach_provenance_header(
                rel,
                restored_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            files.append(EmittedFile(relative_path=rel, content=content, file_kind=kind))

        for d in payload.get("diagnostics", []):
            code = str(d.get("code", "INF-GEN-001"))
            sev_raw = str(d.get("severity", "")).upper()
            sev = ErrorSeverity(sev_raw) if sev_raw in ("INFO", "WARNING", "ERROR") else None
            diags.append(
                ConversionDiagnostic.from_code(
                    code,
                    source_artifact=mapping_ir.artifact_id,
                    node_name=d.get("node_name"),
                    message=sanitize_diagnostic_text(str(d.get("message", ""))),
                    severity=sev,
                )
            )
        return files, diags
