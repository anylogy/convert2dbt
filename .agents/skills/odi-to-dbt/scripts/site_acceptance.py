#!/usr/bin/env python3
"""Air-gapped site acceptance kit for informatica-to-dbt and odi-to-dbt.

Runs on the air-gapped site to verify the environment, record and validate LLM gateway
cassettes outside the repo tree, smoke-test Oracle Exadata 19c reconciliation (including
negative controls), run one pilot parity cycle, and summarize acceptance status.

This file is identical in informatica-to-dbt and odi-to-dbt; keep the copies in step.
"""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import hashlib
import importlib
import importlib.metadata
import importlib.util
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml

SKILL_DIR = Path(__file__).resolve().parents[1]
REQUIRED_REPORT_STEPS = ("gateway-accept", "oracle-smoke", "oracle-parity")
FORBIDDEN_TARGETS = frozenset({"prod", "prd", "production", "live"})
LLM_REQUIRED_VARS = ("LLM_API_BASE_URL", "LLM_API_KEY", "LLM_ALLOWED_HOSTS", "LLM_MODEL")
SAFE_ORACLE_IDENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,29}$")
_SAFE_YAML_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_DENY_TERMS_FILE = "deny-terms.json"
VERSION_RE = re.compile(r"\b(\d+)\.(\d+(?:\.\d+)*)\b")
TELEMETRY_OFF_ENV = {
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
    "DBT_DISABLE_VERSION_CHECK": "true",
    "RECCE_ANONYMOUS_TRACKING": "false",
    "RECCE_DISABLE_TELEMETRY": "1",
}
_ORACLE_ENV_SUFFIXES = (
    "DSN",
    "SOURCE_DSN",
    "TARGET_DSN",
    "USER",
    "SOURCE_USER",
    "TARGET_USER",
    "PASSWORD",
    "SOURCE_PASSWORD",
    "TARGET_PASSWORD",
)
_SKILL_BY_PKG = {"inf2dbt": "informatica-to-dbt", "odi2dbt": "odi-to-dbt"}

SubprocessRunner = Callable[[list[str], Path, dict[str, str]], subprocess.CompletedProcess[str]]


@dataclass(frozen=True)
class SkillContext:
    skill_dir: Path
    skill: str
    pkg: str
    env_prefix: str
    redact_secrets: Callable[[str], str]
    sensitive_shape_counts: Callable[[str], dict[str, int]]
    parse_allowed_hosts: Callable[[str | None], list[str]]
    load_yaml_strict: Callable[[Path], Any]
    find_dbt_executable: Callable[[], str | None]
    reconcile_config_digest: Callable[[Path], Any]
    resolve_oracle_config: Callable[[], Any]
    connect_oracle: Callable[[Any], Any]
    skill_version: str


def detect_skill(skill_dir: Path) -> tuple[str, str]:
    """Return (skill_name, pkg_name) from src/inf2dbt or src/odi2dbt; fail if not unique."""
    found = [pkg for pkg in _SKILL_BY_PKG if (skill_dir / "src" / pkg).is_dir()]
    if len(found) != 1:
        raise RuntimeError(
            f"Expected exactly one of src/inf2dbt or src/odi2dbt under {skill_dir}; "
            f"found {found or 'none'}."
        )
    pkg = found[0]
    return _SKILL_BY_PKG[pkg], pkg


def load_skill_context(skill_dir: Path | None = None) -> SkillContext:
    root = (skill_dir or SKILL_DIR).resolve()
    skill, pkg = detect_skill(root)
    src_dir = str(root / "src")
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)
    pkg_mod = importlib.import_module(pkg)
    redaction = importlib.import_module(f"{pkg}.core.redaction")
    egress = importlib.import_module(f"{pkg}.convert.egress_guard")
    strict_yaml = importlib.import_module(f"{pkg}.core.strict_yaml")
    dbt_val = importlib.import_module(f"{pkg}.validate.dbt_validator")
    oracle_adp = importlib.import_module(f"{pkg}.reconcile.oracle_adapter")
    digest_mod = importlib.import_module(
        f"{pkg}.reconcile.query_builder" if pkg == "inf2dbt" else f"{pkg}.reconcile.runner"
    )
    return SkillContext(
        skill_dir=root,
        skill=skill,
        pkg=pkg,
        env_prefix=pkg.upper(),
        redact_secrets=redaction.redact_secrets,
        sensitive_shape_counts=redaction.sensitive_shape_counts,
        parse_allowed_hosts=egress.parse_allowed_hosts,
        load_yaml_strict=strict_yaml.load_yaml_strict,
        find_dbt_executable=dbt_val.find_dbt_executable,
        reconcile_config_digest=digest_mod.reconcile_config_digest,
        resolve_oracle_config=oracle_adp.resolve_oracle_connection_config,
        connect_oracle=oracle_adp.connect_oracle,
        skill_version=str(getattr(pkg_mod, "__version__", "unknown")),
    )


def _load_gateway_modules(skill_dir: Path) -> tuple[Any, Any]:
    unit_dir = skill_dir / "tests" / "unit"
    if not unit_dir.is_dir():
        raise FileNotFoundError(
            "tests/unit is missing; release archives exclude tests and gateway recording "
            "requires a full checkout (git bundle)."
        )
    unit_str = str(unit_dir)
    if unit_str not in sys.path:
        sys.path.insert(0, unit_str)
    record_mod = importlib.import_module("gateway_record")
    scenarios_mod = importlib.import_module("gateway_scenarios")
    return record_mod, scenarios_mod


def _default_runner(
    cmd: list[str], cwd: Path, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _subprocess_env(base: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ if base is None else base)
    env.update(TELEMETRY_OFF_ENV)
    return env


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pkg_version(name: str) -> str | None:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None


def _env_secret_values(ctx: SkillContext, extra: Iterable[str | None] = ()) -> list[str]:
    vals: set[str] = set()
    for name in ("LLM_API_KEY", "LLM_API_BASE_URL", "LLM_ALLOWED_HOSTS", "TNS_ADMIN"):
        raw = os.environ.get(name, "").strip()
        if raw:
            vals.add(raw)
    api_key_raw = os.environ.get("LLM_API_KEY", "").strip()
    if api_key_raw:
        digest = hashlib.sha256(api_key_raw.encode("utf-8")).hexdigest()
        vals.add(digest)
        vals.add(digest.upper())
    base_url = os.environ.get("LLM_API_BASE_URL", "").strip()
    if base_url:
        host = urlparse(base_url).hostname
        if host:
            vals.add(host)
    for host in ctx.parse_allowed_hosts(os.environ.get("LLM_ALLOWED_HOSTS")):
        if host:
            vals.add(host)
    for suffix in _ORACLE_ENV_SUFFIXES:
        for prefix in (f"{ctx.env_prefix}_ORACLE_", "ORACLE_"):
            raw = os.environ.get(f"{prefix}{suffix}", "").strip()
            if raw:
                vals.add(raw)
    for item in extra:
        if item and item.strip():
            vals.add(item.strip())
    return sorted(vals, key=len, reverse=True)


def _scrub(ctx: SkillContext, text: str, extra_secrets: Iterable[str | None] = ()) -> str:
    out = text or ""
    for val in _env_secret_values(ctx, extra_secrets):
        out = out.replace(val, "<redacted>")
    return ctx.redact_secrets(out)


def _report_paths(work_dir: Path) -> tuple[Path, Path]:
    return work_dir / "report.json", work_dir / "report.md"


def _load_report(work_dir: Path, ctx: SkillContext) -> dict[str, Any]:
    json_path, _ = _report_paths(work_dir)
    if not json_path.exists():
        return {
            "skill": ctx.skill,
            "package": ctx.pkg,
            "skill_version": ctx.skill_version,
            "steps": {},
        }
    data = json.loads(json_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("steps"), dict):
        raise ValueError(f"Corrupt report file: {json_path}")
    return data


def _render_report_md(report: dict[str, Any]) -> str:
    lines = [
        f"# Site Acceptance Report ({report['skill']})",
        "",
        f"Skill version: {report['skill_version']}",
        "",
        "| Step | Status | UTC Time | dbt | oracledb | DB | Config SHA-256 | Reason |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    steps: dict[str, Any] = report.get("steps", {})
    ordered = list(dict.fromkeys([*REQUIRED_REPORT_STEPS, *steps.keys()]))
    for name in ordered:
        entry = steps.get(name)
        if not entry:
            lines.append(f"| {name} | NOT_RUN | - | - | - | - | - | not yet run |")
            continue
        reason = str(entry.get("reason") or "-").replace("|", "/").replace("\n", " ")
        lines.append(
            f"| {name} | {entry['status']} | {entry.get('utc_time') or '-'} "
            f"| {entry.get('dbt_version') or '-'} "
            f"| {entry.get('oracledb_version') or '-'} "
            f"| {entry.get('db_version') or '-'} "
            f"| {entry.get('reconcile_config_sha256') or '-'} "
            f"| {reason} |"
        )
    for name, entry in steps.items():
        diags = entry.get("diagnostics") or []
        if diags:
            lines.extend(["", f"## Diagnostics: {name}", ""])
            for item in diags:
                lines.append(f"- {item}")
    return "\n".join(lines) + "\n"


def _write_step_result(
    ctx: SkillContext,
    work_dir: Path,
    step: str,
    status: str,
    reason: str,
    *,
    dbt_version: str | None = None,
    oracledb_version: str | None = None,
    db_version: str | None = None,
    reconcile_config_sha256: str | None = None,
    diagnostics: Sequence[str] = (),
    details: dict[str, Any] | None = None,
    extra_secrets: Iterable[str | None] = (),
    drop_steps: Sequence[str] = (),
) -> dict[str, Any]:
    if status not in ("PASS", "FAIL", "NOT_RUN"):
        raise ValueError(f"Invalid step status: {status}")
    work_dir.mkdir(parents=True, exist_ok=True)
    report = _load_report(work_dir, ctx)
    report["skill"] = ctx.skill
    report["package"] = ctx.pkg
    report["skill_version"] = ctx.skill_version
    for old_step in drop_steps:
        report["steps"].pop(old_step, None)
    entry = {
        "status": status,
        "reason": _scrub(ctx, reason, extra_secrets),
        "utc_time": _utc_now(),
        "skill_version": ctx.skill_version,
        "dbt_version": dbt_version if dbt_version is not None else _pkg_version("dbt-core"),
        "oracledb_version": (
            oracledb_version if oracledb_version is not None else _pkg_version("oracledb")
        ),
        "db_version": _scrub(ctx, db_version, extra_secrets) if db_version else None,
        "reconcile_config_sha256": reconcile_config_sha256,
        "diagnostics": [_scrub(ctx, d, extra_secrets) for d in diagnostics if d],
        "details": _scrub_obj(ctx, details or {}, extra_secrets),
    }
    report["steps"][step] = entry
    json_path, md_path = _report_paths(work_dir)
    json_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    md_path.write_text(_render_report_md(report), encoding="utf-8")
    return entry


def _scrub_obj(ctx: SkillContext, obj: Any, extra_secrets: Iterable[str | None] = ()) -> Any:
    if isinstance(obj, str):
        return _scrub(ctx, obj, extra_secrets)
    if isinstance(obj, list):
        return [_scrub_obj(ctx, v, extra_secrets) for v in obj]
    if isinstance(obj, dict):
        return {k: _scrub_obj(ctx, v, extra_secrets) for k, v in obj.items()}
    return obj


def _any_env_set(names: Sequence[str]) -> str | None:
    for name in names:
        if os.environ.get(name, "").strip():
            return name
    return None


def _cmd_preflight(ctx: SkillContext, args: argparse.Namespace, runner: SubprocessRunner) -> int:
    diags: list[str] = []
    problems: list[str] = []
    script = ctx.skill_dir / "scripts" / "check_airgap_ready.sh"
    venv_bin = str(Path(sys.executable).parent)
    if not script.is_file():
        problems.append("scripts/check_airgap_ready.sh is missing")
    else:
        try:
            proc = runner(["bash", str(script), venv_bin], ctx.skill_dir, _subprocess_env())
        except (OSError, subprocess.SubprocessError) as exc:
            problems.append(f"check_airgap_ready.sh failed to run: {type(exc).__name__}: {exc}")
        else:
            for chunk in (proc.stdout, proc.stderr):
                if chunk and chunk.strip():
                    diags.append(chunk.strip()[-2000:])
            if proc.returncode != 0:
                problems.append(f"check_airgap_ready.sh exited {proc.returncode}")

    print("Environment variable check (names only):")
    for var in LLM_REQUIRED_VARS:
        is_set = bool(os.environ.get(var, "").strip())
        print(f"  {var}: {'SET' if is_set else 'MISSING'}")
        if not is_set:
            problems.append(f"missing {var}")

    dsn_names = (f"{ctx.env_prefix}_ORACLE_DSN", "ORACLE_DSN")
    user_names = (f"{ctx.env_prefix}_ORACLE_USER", "ORACLE_USER")
    pw_names = (f"{ctx.env_prefix}_ORACLE_PASSWORD", "ORACLE_PASSWORD")
    wallet_names = (f"{ctx.env_prefix}_ORACLE_WALLET_DIR", "TNS_ADMIN")
    found_dsn = _any_env_set(dsn_names)
    found_wallet = _any_env_set(wallet_names)
    found_user = _any_env_set(user_names)
    found_pw = _any_env_set(pw_names)
    print(f"  {'/'.join(dsn_names)}: {'SET (' + found_dsn + ')' if found_dsn else 'MISSING'}")
    if not found_dsn:
        problems.append(f"missing {' or '.join(dsn_names)}")
    if found_wallet:
        print(f"  {'/'.join(wallet_names)}: SET ({found_wallet})")
    else:
        user_state = f"SET ({found_user})" if found_user else "MISSING"
        pw_state = f"SET ({found_pw})" if found_pw else "MISSING"
        print(f"  {'/'.join(user_names)}: {user_state}")
        print(f"  {'/'.join(pw_names)}: {pw_state}")
        if not found_user or not found_pw:
            problems.append(
                f"missing Oracle credentials ({' or '.join(wallet_names)}, or user+password)"
            )

    if not (ctx.skill_dir / "tests" / "unit").is_dir():
        problems.append(
            "tests/unit is missing (release archives exclude tests; use a full checkout)"
        )

    status = "PASS" if not problems else "FAIL"
    reason = "all preflight checks passed" if not problems else "; ".join(problems)
    _write_step_result(ctx, args.work_dir, "preflight", status, reason, diagnostics=diags)
    print(f"preflight: {status} - {_scrub(ctx, reason)}")
    return 0 if status == "PASS" else 1


def _is_ip_literal(host: str) -> bool:
    try:
        ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        return False
    return True


def _parent_domains(host: str) -> list[str]:
    clean = host.strip().lower().strip(".")
    if not clean or _is_ip_literal(clean):
        return []
    labels = clean.split(".")
    if len(labels) < 3:
        return []
    return [".".join(labels[i:]) for i in range(1, len(labels) - 1)]


def _host_pattern(term: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![A-Za-z0-9-]){re.escape(term)}(?![A-Za-z0-9-])", re.IGNORECASE)


def _ident_pattern(term: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![A-Za-z0-9_]){re.escape(term)}(?![A-Za-z0-9_])", re.IGNORECASE)


def _local_hostnames() -> list[str]:
    names: set[str] = set()
    for raw in (socket.gethostname(), socket.getfqdn()):
        h = (raw or "").strip().lower().strip(".")
        if not h or h in ("localhost", "localhost.localdomain"):
            continue
        names.add(h)
        short = h.split(".", 1)[0]
        if short and short != "localhost":
            names.add(short)
    return sorted(names, key=len, reverse=True)


def _local_username() -> str | None:
    try:
        name = getpass.getuser()
    except (KeyError, OSError):
        name = os.environ.get("USER") or os.environ.get("LOGNAME") or ""
    name = (name or "").strip()
    return name or None


def _normalize_deny_terms(terms: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw in terms:
        clean = raw.strip()
        if not clean:
            continue
        low = clean.lower()
        if low not in seen:
            seen.add(low)
            out.append(clean)
    return out


def _deny_terms_path(work_dir: Path) -> Path:
    return work_dir / _DENY_TERMS_FILE


def _save_deny_terms(work_dir: Path, terms: Sequence[str]) -> Path:
    work_dir.mkdir(parents=True, exist_ok=True)
    path = _deny_terms_path(work_dir)
    path.write_text(json.dumps({"deny_terms": list(terms)}, indent=2) + "\n", encoding="utf-8")
    return path


def _load_deny_terms(work_dir: Path) -> list[str]:
    path = _deny_terms_path(work_dir)
    if not path.is_file():
        raise ValueError(f"missing {_DENY_TERMS_FILE} in {work_dir}; run gateway-record first")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"corrupt {_DENY_TERMS_FILE}: {type(exc).__name__}") from exc
    if not isinstance(data, dict) or set(data.keys()) != {"deny_terms"}:
        raise ValueError(f"corrupt {_DENY_TERMS_FILE}: expected object with 'deny_terms' list")
    raw_terms = data["deny_terms"]
    if not isinstance(raw_terms, list) or not all(
        isinstance(t, str) and t.strip() for t in raw_terms
    ):
        raise ValueError(f"corrupt {_DENY_TERMS_FILE}: 'deny_terms' must be non-empty strings")
    return _normalize_deny_terms(raw_terms)


def _require_llm_env(
    ctx: SkillContext, *, require_model: bool
) -> tuple[str, str, list[str], str, list[str]]:
    api_key = os.environ.get("LLM_API_KEY") or ""
    base_url = os.environ.get("LLM_API_BASE_URL", "").strip()
    allowed_hosts = ctx.parse_allowed_hosts(os.environ.get("LLM_ALLOWED_HOSTS", ""))
    model = os.environ.get("LLM_MODEL", "").strip()
    missing: list[str] = []
    if not api_key.strip():
        missing.append("LLM_API_KEY")
    if not base_url or not urlparse(base_url).hostname:
        missing.append("LLM_API_BASE_URL")
    if not allowed_hosts:
        missing.append("LLM_ALLOWED_HOSTS")
    if require_model and not model:
        missing.append("LLM_MODEL")
    return api_key, base_url, allowed_hosts, model, missing


def _walk_decoded_findings(
    obj: Any,
    loc: str,
    scan_fn: Callable[[str], set[str]],
    *,
    json_depth: int = 0,
) -> Iterable[tuple[str, str]]:
    if isinstance(obj, str):
        for kind in sorted(scan_fn(obj)):
            yield loc, kind
        stripped = obj.strip()
        if json_depth < 5 and stripped and stripped[0] in '{["':
            try:
                parsed = json.loads(stripped)
            except ValueError:
                return
            if isinstance(parsed, (dict, list, str)) and parsed != obj:
                yield from _walk_decoded_findings(
                    parsed, f"{loc}<json>", scan_fn, json_depth=json_depth + 1
                )
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            yield from _walk_decoded_findings(
                item, f"{loc}[{idx}]", scan_fn, json_depth=json_depth
            )
    elif isinstance(obj, dict):
        for idx, (k, v) in enumerate(obj.items()):
            if isinstance(k, str):
                key_loc = f"{loc}.<key[{idx}]>"
                key_findings = list(
                    _walk_decoded_findings(k, key_loc, scan_fn, json_depth=json_depth)
                )
                if not key_findings and _SAFE_YAML_KEY_RE.fullmatch(k):
                    child_loc = f"{loc}.{k}"
                else:
                    child_loc = key_loc
                yield from key_findings
            else:
                child_loc = f"{loc}[{idx}]"
            yield from _walk_decoded_findings(v, child_loc, scan_fn, json_depth=json_depth)


def scan_cassettes(
    ctx: SkillContext,
    files: Sequence[Path],
    *,
    api_key: str | None,
    base_url: str | None,
    allowed_hosts: Sequence[str],
    deny_terms: Sequence[str],
) -> tuple[list[tuple[Path, int | str, str]], list[tuple[Path, str]]]:
    """Scan cassette files for leaks without printing values or modifying files."""
    api_key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest().lower() if api_key else None

    host_terms: list[tuple[str, re.Pattern[str]]] = []
    parsed_host = urlparse(base_url or "").hostname if base_url else None
    if parsed_host:
        host_terms.append(("gateway_host", _host_pattern(parsed_host)))
        for parent in _parent_domains(parsed_host):
            host_terms.append(("parent_domain", _host_pattern(parent)))
    for ah in allowed_hosts:
        clean = ah.strip()
        if clean:
            host_terms.append(("allowed_host", _host_pattern(clean)))
    for lh in _local_hostnames():
        host_terms.append(("local_hostname", _host_pattern(lh)))

    user = _local_username()
    user_pat = _ident_pattern(user) if user else None
    deny_list = [t for t in (d.strip().lower() for d in deny_terms) if t]

    def _scan_text_kinds(value: str) -> set[str]:
        seen_kinds: set[str] = set()
        if api_key and api_key in value:
            seen_kinds.add("api_key")
        value_low = value.lower()
        if api_key_hash and api_key_hash in value_low:
            seen_kinds.add("api_key_hash")
        for kind, pat in host_terms:
            if pat.search(value):
                seen_kinds.add(kind)
        if user_pat and user_pat.search(value):
            seen_kinds.add("local_username")
        if any(term in value_low for term in deny_list):
            seen_kinds.add("deny_term")
        for kind in ctx.sensitive_shape_counts(value):
            seen_kinds.add(kind)
        return seen_kinds

    findings: list[tuple[Path, int | str, str]] = []
    models: list[tuple[Path, str]] = []
    for path in sorted(files):
        text = path.read_text(encoding="utf-8")
        doc: Any = None
        try:
            doc = yaml.safe_load(text)
            if isinstance(doc, dict) and isinstance(doc.get("model"), str) and doc["model"]:
                models.append((path, doc["model"]))
        except yaml.YAMLError:
            findings.append((path, 1, "invalid_yaml"))
        line_kinds: set[str] = set()
        for lineno, line in enumerate(text.splitlines(), start=1):
            seen_kinds = _scan_text_kinds(line)
            line_kinds.update(seen_kinds)
            for kind in sorted(seen_kinds):
                findings.append((path, lineno, kind))
        if doc is not None:
            seen_doc: set[tuple[str, str]] = set()
            for loc, kind in _walk_decoded_findings(doc, "$", _scan_text_kinds):
                if kind not in line_kinds and (loc, kind) not in seen_doc:
                    seen_doc.add((loc, kind))
                    findings.append((path, loc, kind))
    return findings, models


def _print_scan_summary(
    findings: Sequence[tuple[Path, int | str, str]], models: Sequence[tuple[Path, str]]
) -> list[str]:
    for path, model in models:
        print(f"REVIEW: recorded model name (becomes public): {model} ({path.name})")
    lines: list[str] = []
    for path, loc, kind in findings:
        msg = f"{path}:{loc}:{kind}"
        print(f"LEAK: {msg}")
        lines.append(f"{path.name}:{loc}:{kind}")
    return lines


def _gateway_dir_problem(ctx: SkillContext, gateway_dir: Path) -> str | None:
    resolved = gateway_dir.resolve()
    tests_dir = (ctx.skill_dir / "tests").resolve()
    if resolved == tests_dir or resolved.is_relative_to(tests_dir):
        return f"refusing to record straight into {tests_dir}; choose a --work-dir outside tests/"
    return None


def _cmd_gateway_record(ctx: SkillContext, args: argparse.Namespace) -> int:
    gateway_dir = args.work_dir / "gateway"
    dir_problem = _gateway_dir_problem(ctx, gateway_dir)
    if dir_problem:
        print(f"gateway-record: FAIL - {dir_problem}", file=sys.stderr)
        return 1

    def _record_result(
        status: str,
        reason: str,
        *,
        diagnostics: Sequence[str] = (),
        details: dict[str, Any] | None = None,
    ) -> None:
        _write_step_result(
            ctx,
            args.work_dir,
            "gateway-record",
            status,
            reason,
            diagnostics=diagnostics,
            details=details,
            drop_steps=("gateway-accept",),
        )

    try:
        record_mod, scenarios_mod = _load_gateway_modules(ctx.skill_dir)
    except Exception as exc:
        reason = str(exc)
        _record_result("FAIL", reason)
        print(f"gateway-record: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1

    api_key, base_url, allowed_hosts, model, missing = _require_llm_env(ctx, require_model=True)
    ca_bundle = os.environ.get("LLM_CA_BUNDLE", "").strip() or None
    if missing:
        reason = f"missing {', '.join(missing)}"
        _record_result("FAIL", reason)
        print(f"gateway-record: FAIL - {reason}", file=sys.stderr)
        return 1

    settings = record_mod.GatewaySettings(
        base_url=base_url,
        allowed_hosts=allowed_hosts,
        model=model,
        ca_bundle=ca_bundle,
        api_key=api_key,
    )
    if gateway_dir.is_dir():
        for old in gateway_dir.glob(f"{record_mod.RECORDED_PREFIX}*.yml"):
            old.unlink()

    try:
        written = record_mod.record_scenarios(
            list(scenarios_mod.SCENARIOS.values()),
            settings,
            out_dir=gateway_dir,
            skill=scenarios_mod.SKILL,
        )
    except Exception as exc:
        reason = f"recording failed: {type(exc).__name__}: {exc}"
        _record_result("FAIL", reason)
        print(f"gateway-record: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1

    deny_terms = _normalize_deny_terms(args.deny_term or [])
    try:
        _save_deny_terms(args.work_dir, deny_terms)
    except OSError as exc:
        reason = f"failed to write {_DENY_TERMS_FILE}: {type(exc).__name__}: {exc}"
        _record_result("FAIL", reason)
        print(f"gateway-record: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1

    files = sorted(Path(p) for p in written)
    findings, models = scan_cassettes(
        ctx,
        files,
        api_key=api_key,
        base_url=base_url,
        allowed_hosts=allowed_hosts,
        deny_terms=deny_terms,
    )
    finding_lines = _print_scan_summary(findings, models)
    details = {
        "cassettes": [p.name for p in files],
        "review_models": sorted({m for _, m in models}),
        "leak_count": len(findings),
    }
    if findings:
        reason = f"leak scan found {len(findings)} finding(s); files were not modified"
        _record_result("FAIL", reason, diagnostics=finding_lines, details=details)
        print(f"gateway-record: FAIL - {reason}", file=sys.stderr)
        return 1

    reason = f"recorded {len(files)} scenario(s) cleanly into {gateway_dir}"
    _record_result("PASS", reason, details=details)
    print(f"gateway-record: PASS - {len(files)} cassette(s) recorded and scanned clean")
    return 0


def _cmd_gateway_accept(
    ctx: SkillContext, args: argparse.Namespace, runner: SubprocessRunner
) -> int:
    reviewer = (args.reviewed_by or "").strip()
    if not reviewer:
        reason = "--reviewed-by must be non-empty"
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
        print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
        return 1

    try:
        record_mod, scenarios_mod = _load_gateway_modules(ctx.skill_dir)
    except Exception as exc:
        reason = str(exc)
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
        print(f"gateway-accept: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1

    api_key, base_url, allowed_hosts, _model, env_missing = _require_llm_env(
        ctx, require_model=False
    )
    if env_missing:
        reason = f"missing {', '.join(env_missing)}"
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
        print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
        return 1

    try:
        saved_deny_terms = _load_deny_terms(args.work_dir)
    except ValueError as exc:
        reason = str(exc)
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
        print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
        return 1

    gateway_dir = args.work_dir / "gateway"
    expected_names = sorted(scenarios_mod.SCENARIOS)
    expected_files = [gateway_dir / f"{record_mod.RECORDED_PREFIX}{n}.yml" for n in expected_names]
    missing = [p.name for p in expected_files if not p.is_file()]
    if missing:
        reason = f"missing recorded scenario cassette(s): {', '.join(missing)}"
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
        print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
        return 1

    for name, path in zip(expected_names, expected_files, strict=True):
        try:
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            reason = f"invalid YAML in {path.name}: {exc}"
            _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
            print(f"gateway-accept: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
            return 1
        if (
            not isinstance(doc, dict)
            or doc.get("source") != "recorded"
            or doc.get("skill") != scenarios_mod.SKILL
            or doc.get("scenario") != name
        ):
            reason = f"cassette {path.name} does not match scenario '{name}' for {ctx.skill}"
            _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason)
            print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
            return 1

    merged_deny_terms = _normalize_deny_terms([*saved_deny_terms, *(args.deny_term or [])])
    findings, models = scan_cassettes(
        ctx,
        expected_files,
        api_key=api_key,
        base_url=base_url,
        allowed_hosts=allowed_hosts,
        deny_terms=merged_deny_terms,
    )
    finding_lines = _print_scan_summary(findings, models)
    if findings:
        reason = f"leak scan failed with {len(findings)} finding(s); nothing copied"
        _write_step_result(
            ctx,
            args.work_dir,
            "gateway-accept",
            "FAIL",
            reason,
            diagnostics=finding_lines,
        )
        print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
        return 1

    dest_dir = ctx.skill_dir / "tests" / "unit" / "gateway_cassettes"
    dest_dir.mkdir(parents=True, exist_ok=True)
    backups: dict[Path, bytes | None] = {}
    for src in expected_files:
        dest = dest_dir / src.name
        backups[dest] = dest.read_bytes() if dest.exists() else None

    def _restore() -> None:
        for dest, data in backups.items():
            if data is None:
                dest.unlink(missing_ok=True)
            else:
                dest.write_bytes(data)

    diags: list[str] = []
    succeeded = False
    try:
        for src in expected_files:
            shutil.copyfile(src, dest_dir / src.name)
        cmd = [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "tests/unit/test_gateway_recordings.py",
            "tests/unit/test_gateway_replay.py",
        ]
        proc = runner(cmd, ctx.skill_dir, _subprocess_env())
        for chunk in (proc.stdout, proc.stderr):
            if chunk and chunk.strip():
                diags.append(chunk.strip()[-2000:])
        if proc.returncode != 0:
            reason = f"pytest replay exited {proc.returncode}; previous cassettes restored"
            _write_step_result(
                ctx, args.work_dir, "gateway-accept", "FAIL", reason, diagnostics=diags
            )
            print(f"gateway-accept: FAIL - {reason}", file=sys.stderr)
            return 1
        details = {
            "reviewed_by": reviewer,
            "cassettes": [p.name for p in expected_files],
            "review_models": sorted({m for _, m in models}),
        }
        reason = f"accepted {len(expected_files)} cassette(s) (reviewed by {reviewer})"
        _write_step_result(
            ctx, args.work_dir, "gateway-accept", "PASS", reason, diagnostics=diags, details=details
        )
        succeeded = True
        print(f"gateway-accept: PASS - {reason}")
        return 0
    except Exception as exc:
        reason = f"accept failed ({type(exc).__name__}: {exc}); previous cassettes restored"
        _write_step_result(ctx, args.work_dir, "gateway-accept", "FAIL", reason, diagnostics=diags)
        print(f"gateway-accept: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1
    finally:
        if not succeeded:
            _restore()


def _exec_ddl(conn: Any, sql: str) -> None:
    cur = conn.cursor()
    try:
        cur.execute(sql)
    finally:
        cur.close()


def _detect_oracle_version(ex: Any) -> str | None:
    queries = (
        "SELECT version_full FROM product_component_version WHERE product LIKE 'Oracle%'",
        "SELECT version FROM product_component_version WHERE product LIKE 'Oracle%'",
        "SELECT banner FROM v$version WHERE banner LIKE 'Oracle Database%'",
    )
    for sql in queries:
        try:
            _headers, rows = ex.fetch(sql)
        except Exception:
            continue
        if rows and rows[0] and rows[0][0]:
            raw = str(rows[0][0]).strip()
            match = VERSION_RE.search(raw)
            return match.group(0) if match else raw
    return None


def _detect_exadata(ex: Any) -> str:
    try:
        _headers, rows = ex.fetch("SELECT COUNT(*) FROM v$cell")
    except Exception:
        return "not checked"
    if not rows or rows[0][0] is None:
        return "not checked"
    count = int(rows[0][0])
    return f"yes ({count} cell(s))" if count > 0 else "no"


def _smoke_table_ddl(schema: str, table: str) -> str:
    return (
        f'CREATE TABLE "{schema}"."{table}" ('
        '"ID" NUMBER(18,0) NOT NULL, '
        '"AMT" NUMBER(18,2), '
        '"NOTE" VARCHAR2(200 CHAR), '
        '"TXN_DT" DATE NOT NULL, '
        '"EVENT_TS" TIMESTAMP(6)'
        ") PARTITION BY RANGE (\"TXN_DT\") INTERVAL (NUMTODSINTERVAL(1, 'DAY')) ("
        "PARTITION P_INIT VALUES LESS THAN (DATE '2026-01-01')"
        ")"
    )


def _smoke_inserts(schema: str, table: str, *, changed_value: bool) -> list[str]:
    amt_row3 = "401.00" if changed_value else "400.00"
    return [
        f'INSERT INTO "{schema}"."{table}" ("ID", "AMT", "NOTE", "TXN_DT", "EVENT_TS") VALUES '
        "(1, 125.50, 'İstanbul çağrı işlem', DATE '2026-01-01', "
        "TIMESTAMP '2026-01-01 08:15:30.123456')",
        f'INSERT INTO "{schema}"."{table}" ("ID", "AMT", "NOTE", "TXN_DT", "EVENT_TS") VALUES '
        "(2, NULL, NULL, DATE '2026-01-01', NULL)",
        f'INSERT INTO "{schema}"."{table}" ("ID", "AMT", "NOTE", "TXN_DT", "EVENT_TS") VALUES '
        f"(3, {amt_row3}, 'ğüşiöçĞÜŞİÖÇ', DATE '2026-01-02', "
        "TIMESTAMP '2026-01-02 23:59:59.000000')",
    ]


def _write_smoke_config(
    ctx: SkillContext,
    path: Path,
    *,
    model_name: str,
    src_fqn: str,
    tgt_fqn: str,
    start: str,
    end: str,
) -> None:
    cfg: dict[str, Any] = {"engine": "oracle", "tier": "all"}
    if ctx.pkg == "odi2dbt":
        cfg["dialect"] = "oracle"
    cfg["tables"] = [
        {
            "model_name": model_name,
            "source_table": src_fqn,
            "target_table": tgt_fqn,
            "join_columns": ["ID"],
            "partition_key": "TXN_DT",
            "partition_window": {"start": start, "end": end, "granularity": "day"},
            "hash_algorithm": "sha256",
        }
    ]
    path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")


def _extract_tier_verdicts(pkg: str, stdout: str) -> tuple[dict[str, str] | None, str | None]:
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError as exc:
        return None, f"invalid JSON from reconcile: {exc}"
    if not isinstance(payload, dict):
        return None, "reconcile output is not a JSON object"
    rows = payload.get("reconciliations" if pkg == "inf2dbt" else "results")
    if not isinstance(rows, list) or not rows:
        return None, "reconcile output has no tier results"
    verdicts: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict) or "tier" not in row or "verdict" not in row:
            return None, "reconcile tier row is missing tier or verdict"
        verdicts[str(row["tier"])] = str(row["verdict"])
    return verdicts, None


def _cmd_oracle_smoke(ctx: SkillContext, args: argparse.Namespace, runner: SubprocessRunner) -> int:
    schema_raw = (args.schema or "").strip()
    if not SAFE_ORACLE_IDENT_RE.fullmatch(schema_raw):
        reason = "invalid --schema identifier (must match [A-Za-z][A-Za-z0-9_$#]{0,29})"
        _write_step_result(ctx, args.work_dir, "oracle-smoke", "FAIL", reason)
        print(f"oracle-smoke: FAIL - {reason}", file=sys.stderr)
        return 1
    if not args.allow_create_tables:
        reason = "refused without --allow-create-tables"
        _write_step_result(ctx, args.work_dir, "oracle-smoke", "FAIL", reason)
        print(f"oracle-smoke: FAIL - {reason}", file=sys.stderr)
        return 1

    schema = schema_raw.upper()
    cfg = ctx.resolve_oracle_config()
    if cfg is None:
        reason = "Oracle DSN is not configured in environment variables or wallet"
        _write_step_result(ctx, args.work_dir, "oracle-smoke", "FAIL", reason)
        print(f"oracle-smoke: FAIL - {reason}", file=sys.stderr)
        return 1

    extra_secrets = [cfg.dsn, cfg.user, cfg.password]
    oracle_ex = None
    created: list[str] = []
    failed_drops: list[str] = []
    diags: list[str] = []
    db_version: str | None = None
    exadata = "not checked"
    problems: list[str] = []
    check_results: dict[str, str] = {}

    try:
        oracle_ex = ctx.connect_oracle(cfg)
        db_version = _detect_oracle_version(oracle_ex)
        if not db_version or not db_version.startswith("19."):
            problems.append(f"Oracle version 19.x required, got {db_version or 'unreadable'}")
        else:
            exadata = _detect_exadata(oracle_ex)
            run_tag = uuid.uuid4().hex[:8].upper()
            prefix = f"C2D_{run_tag}_"
            src_tbl = f"{prefix}SRC"
            eq_tbl = f"{prefix}EQ"
            diff_tbl = f"{prefix}DIFF"
            all_tbls = (src_tbl, eq_tbl, diff_tbl)
            in_list = ", ".join(f"'{t}'" for t in all_tbls)
            _headers, existing = oracle_ex.fetch(
                f"SELECT table_name FROM all_tables WHERE owner = '{schema}' "
                f"AND table_name IN ({in_list})"
            )
            if existing:
                names = ", ".join(str(r[0]) for r in existing)
                problems.append(f"refusing to touch existing table(s): {names}")
            else:
                conn = oracle_ex.connection
                for tbl in all_tbls:
                    _exec_ddl(conn, _smoke_table_ddl(schema, tbl))
                    created.append(tbl)
                for tbl, changed in ((src_tbl, False), (eq_tbl, False), (diff_tbl, True)):
                    for stmt in _smoke_inserts(schema, tbl, changed_value=changed):
                        _exec_ddl(conn, stmt)
                if hasattr(conn, "commit"):
                    conn.commit()

                smoke_dir = args.work_dir / "smoke"
                smoke_dir.mkdir(parents=True, exist_ok=True)
                state_db = smoke_dir / f"smoke-{run_tag.lower()}.db"
                cases = (
                    ("equal", eq_tbl, "2026-01-01", "2026-01-03"),
                    ("changed_value", diff_tbl, "2026-01-01", "2026-01-03"),
                    ("empty_window", eq_tbl, "2026-02-01", "2026-02-02"),
                )
                for label, tgt_tbl, start, end in cases:
                    cfg_path = smoke_dir / f"{run_tag.lower()}-{label}.yml"
                    _write_smoke_config(
                        ctx,
                        cfg_path,
                        model_name=f"smoke_{label}",
                        src_fqn=f"{schema}.{src_tbl}",
                        tgt_fqn=f"{schema}.{tgt_tbl}",
                        start=start,
                        end=end,
                    )
                    cmd = [
                        sys.executable,
                        "-m",
                        f"{ctx.pkg}.cli",
                        "reconcile",
                        "--config",
                        str(cfg_path),
                        "--engine",
                        "oracle",
                        "--tier",
                        "all",
                        "--cycle-id",
                        f"smoke-{run_tag.lower()}-{label}",
                        "--state-db",
                        str(state_db),
                        "--format",
                        "json",
                    ]
                    proc = runner(cmd, ctx.skill_dir, _subprocess_env())
                    verdicts, err = _extract_tier_verdicts(ctx.pkg, proc.stdout or "")
                    if err:
                        problems.append(f"{label}: {err}")
                        check_results[label] = "FAIL"
                        continue
                    assert verdicts is not None
                    expected_tiers = {"schema", "count", "row", "data"}
                    if label == "equal":
                        ok = (
                            proc.returncode == 0
                            and set(verdicts) == expected_tiers
                            and all(v == "PASS" for v in verdicts.values())
                        )
                        check_results[label] = "PASS" if ok else "FAIL"
                        if not ok:
                            problems.append(
                                f"equal tables did not pass all 4 tiers (rc={proc.returncode}, "
                                f"verdicts={verdicts})"
                            )
                    elif label == "changed_value":
                        ok = (
                            proc.returncode != 0
                            and set(verdicts) == expected_tiers
                            and "FAIL" in verdicts.values()
                            and "NOT_RUN" not in verdicts.values()
                        )
                        check_results[label] = "PASS" if ok else "FAIL"
                        if not ok:
                            problems.append(
                                f"changed_value negative control did not FAIL "
                                f"(rc={proc.returncode}, verdicts={verdicts})"
                            )
                    else:
                        data_tiers = ("count", "row", "data")
                        ok = (
                            proc.returncode != 0
                            and set(verdicts) == expected_tiers
                            and "FAIL" not in verdicts.values()
                            and all(verdicts[t] == "NOT_RUN" for t in data_tiers)
                        )
                        check_results[label] = "PASS" if ok else "FAIL"
                        if not ok:
                            problems.append(
                                f"empty_window negative control was not NOT_RUN "
                                f"(rc={proc.returncode}, verdicts={verdicts})"
                            )
                    if proc.stderr and proc.stderr.strip():
                        diags.append(f"{label}: {proc.stderr.strip()[-1000:]}")
    except Exception as exc:
        problems.append(f"{type(exc).__name__}: {exc}")
    finally:
        if oracle_ex is not None:
            for tbl in reversed(created):
                try:
                    _exec_ddl(oracle_ex.connection, f'DROP TABLE "{schema}"."{tbl}" PURGE')
                except Exception as exc:
                    failed_drops.append(tbl)
                    diags.append(f"failed to drop {tbl}: {type(exc).__name__}: {exc}")
            try:
                oracle_ex.close()
            except Exception as exc:
                diags.append(f"failed to close connection: {type(exc).__name__}: {exc}")

    if failed_drops:
        problems.append(f"could not drop table(s): {', '.join(failed_drops)}")

    status = "PASS" if not problems else "FAIL"
    reason = (
        f"Oracle {db_version} (Exadata: {exadata}); all smoke checks passed"
        if not problems
        else "; ".join(problems)
    )
    details = {
        "exadata": exadata,
        "checks": check_results,
        "created_tables": created,
        "failed_drops": failed_drops,
    }
    _write_step_result(
        ctx,
        args.work_dir,
        "oracle-smoke",
        status,
        reason,
        db_version=db_version,
        diagnostics=diags,
        details=details,
        extra_secrets=extra_secrets,
    )
    print(f"oracle-smoke: {status} - exadata={exadata} - {_scrub(ctx, reason, extra_secrets)}")
    return 0 if status == "PASS" else 1


def _validate_profile_target(
    ctx: SkillContext, dbt_dir: Path, profiles_dir: Path, target: str
) -> str | None:
    proj_path = dbt_dir / "dbt_project.yml"
    prof_path = profiles_dir / "profiles.yml"
    if not proj_path.is_file():
        return f"missing {proj_path}"
    if not prof_path.is_file():
        return f"missing {prof_path}"
    try:
        proj = ctx.load_yaml_strict(proj_path)
        profiles = ctx.load_yaml_strict(prof_path)
    except Exception as exc:
        return f"failed to parse dbt YAML: {exc}"
    if not isinstance(proj, dict) or not isinstance(proj.get("profile"), str):
        return "dbt_project.yml is missing a string 'profile' key"
    profile_name = proj["profile"].strip()
    if not profile_name:
        return "dbt_project.yml has an empty 'profile' key"
    if not isinstance(profiles, dict) or not isinstance(profiles.get(profile_name), dict):
        return f"profiles.yml has no entry for profile '{profile_name}'"
    default_target = profiles[profile_name].get("target")
    if not isinstance(default_target, str) or not default_target.strip():
        return f"profiles.yml profile '{profile_name}' has no default 'target'"
    if default_target.strip() != target:
        return (
            f"profiles.yml default target '{default_target.strip()}' does not match "
            f"--target '{target}'"
        )
    return None


def _check_cli_json_ok(pkg: str, step_name: str, stdout: str) -> bool:
    try:
        payload = json.loads(stdout or "")
    except json.JSONDecodeError:
        return False
    if not isinstance(payload, dict):
        return False
    if step_name == "validate":
        return payload.get("status" if pkg == "inf2dbt" else "overall") == "PASS"
    if step_name == "reconcile":
        if pkg == "inf2dbt":
            return payload.get("status") == "PASS"
        return payload.get("passed") is True
    return payload.get("ledger_integrity") != "BROKEN" and not payload.get("failing")


def _cmd_oracle_parity(
    ctx: SkillContext, args: argparse.Namespace, runner: SubprocessRunner
) -> int:
    substeps = {k: "NOT_RUN" for k in ("validate", "dbt_build", "reconcile", "status")}
    cfg_path = args.reconcile_config
    dbt_dir = args.dbt_dir
    ir_dir = args.ir_dir
    profiles_dir = args.profiles_dir
    state_db = (
        args.state_db
        if args.state_db is not None
        else (Path.cwd() / f".{ctx.pkg}" / "state.db")
    ).resolve()
    target = (args.target or "").strip()
    config_sha256: str | None = None
    diags: list[str] = []

    def _refuse(reason: str) -> int:
        _write_step_result(
            ctx,
            args.work_dir,
            "oracle-parity",
            "FAIL",
            reason,
            reconcile_config_sha256=config_sha256,
            diagnostics=diags,
            details={"substeps": substeps},
        )
        print(f"oracle-parity: FAIL - {_scrub(ctx, reason)}", file=sys.stderr)
        return 1

    if cfg_path.is_file():
        try:
            config_sha256 = str(ctx.reconcile_config_digest(cfg_path).sha256)
        except Exception as exc:
            return _refuse(f"cannot read reconcile config: {exc}")
    else:
        return _refuse(f"reconcile config not found: {cfg_path}")

    if not args.confirm_build:
        return _refuse("refused without --confirm-build (dbt build writes to the database)")
    if not target or target.lower() in FORBIDDEN_TARGETS:
        return _refuse(f"refused target name '{target}'")
    if not (args.select or "").strip():
        return _refuse("--select must be non-empty")
    if not (args.cycle_id or "").strip():
        return _refuse("--cycle-id must be non-empty")
    if not dbt_dir.is_dir():
        return _refuse(f"dbt directory not found: {dbt_dir}")
    if not ir_dir.is_dir():
        return _refuse(f"IR directory not found: {ir_dir}")
    if not profiles_dir.is_dir():
        return _refuse(f"profiles directory not found: {profiles_dir}")
    if not state_db.is_file():
        return _refuse(f"state database not found: {state_db}")

    prof_err = _validate_profile_target(ctx, dbt_dir, profiles_dir, target)
    if prof_err:
        return _refuse(prof_err)

    dbt_bin = ctx.find_dbt_executable()
    if not dbt_bin:
        return _refuse("dbt executable not found")

    env = _subprocess_env()
    steps = (
        (
            "validate",
            [
                sys.executable,
                "-m",
                f"{ctx.pkg}.cli",
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "oracle",
                "--profiles-dir",
                str(profiles_dir),
                "--dbt-compile",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            ctx.skill_dir,
        ),
        (
            "dbt_build",
            [
                dbt_bin,
                "build",
                "--project-dir",
                str(dbt_dir),
                "--profiles-dir",
                str(profiles_dir),
                "--target",
                target,
                "--select",
                args.select,
            ],
            dbt_dir,
        ),
        (
            "reconcile",
            [
                sys.executable,
                "-m",
                f"{ctx.pkg}.cli",
                "reconcile",
                "--config",
                str(cfg_path),
                "--engine",
                "oracle",
                "--tier",
                "all",
                "--dbt-dir",
                str(dbt_dir),
                "--cycle-id",
                args.cycle_id,
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            ctx.skill_dir,
        ),
        (
            "status",
            [
                sys.executable,
                "-m",
                f"{ctx.pkg}.cli",
                "status",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            ctx.skill_dir,
        ),
    )

    for step_name, cmd, cwd in steps:
        try:
            proc = runner(cmd, cwd, env)
        except Exception as exc:
            substeps[step_name] = "FAIL"
            diags.append(f"{step_name}: {type(exc).__name__}: {exc}")
            return _refuse(f"{step_name} failed to execute")
        for chunk in (proc.stdout, proc.stderr):
            if chunk and chunk.strip():
                diags.append(f"{step_name}: {chunk.strip()[-1500:]}")
        ok = proc.returncode == 0
        if ok and step_name in ("validate", "reconcile", "status"):
            ok = _check_cli_json_ok(ctx.pkg, step_name, proc.stdout or "")
        substeps[step_name] = "PASS" if ok else "FAIL"
        if not ok:
            return _refuse(f"{step_name} failed (rc={proc.returncode})")

    reason = f"pilot parity cycle '{args.cycle_id}' passed all 4 steps"
    _write_step_result(
        ctx,
        args.work_dir,
        "oracle-parity",
        "PASS",
        reason,
        reconcile_config_sha256=config_sha256,
        diagnostics=diags,
        details={"substeps": substeps, "cycle_id": args.cycle_id, "target": target},
    )
    print(f"oracle-parity: PASS - {reason}")
    return 0


def _cmd_report(ctx: SkillContext, args: argparse.Namespace) -> int:
    try:
        report = _load_report(args.work_dir, ctx)
    except Exception as exc:
        print(f"report: FAIL - {_scrub(ctx, str(exc))}", file=sys.stderr)
        return 1
    steps = report.get("steps", {})
    all_pass = True
    for name in REQUIRED_REPORT_STEPS:
        entry = steps.get(name)
        status = entry["status"] if isinstance(entry, dict) else "NOT_RUN"
        reason = entry.get("reason", "") if isinstance(entry, dict) else "missing"
        print(f"{name}: {status} - {reason}")
        if status != "PASS":
            all_pass = False
    for name, entry in steps.items():
        if name not in REQUIRED_REPORT_STEPS and isinstance(entry, dict):
            print(f"{name}: {entry['status']} - {entry.get('reason', '')}")
    return 0 if all_pass else 1


def build_parser(default_work_dir: Path) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Air-gapped site acceptance kit.")
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_work_dir(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--work-dir",
            type=Path,
            default=default_work_dir,
            help="Directory for staged cassettes and reports (default: <skill>/.site-acceptance).",
        )

    p_pre = sub.add_parser("preflight", help="Check air-gap readiness, env vars, and tests/unit.")
    _add_work_dir(p_pre)

    p_rec = sub.add_parser("gateway-record", help="Record LLM gateway replies and scan for leaks.")
    _add_work_dir(p_rec)
    p_rec.add_argument("--deny-term", action="append", default=[], help="Extra forbidden term.")

    p_acc = sub.add_parser("gateway-accept", help="Re-scan, copy cassettes, and run replay tests.")
    _add_work_dir(p_acc)
    p_acc.add_argument("--reviewed-by", required=True, help="Reviewer name.")
    p_acc.add_argument("--deny-term", action="append", default=[], help="Extra forbidden term.")

    p_smk = sub.add_parser("oracle-smoke", help="Smoke-test Oracle 19c reconcile with controls.")
    _add_work_dir(p_smk)
    p_smk.add_argument("--schema", required=True, help="Schema for temporary smoke tables.")
    p_smk.add_argument(
        "--allow-create-tables",
        action="store_true",
        help="Confirm creating and dropping temporary synthetic tables.",
    )

    p_par = sub.add_parser("oracle-parity", help="Run one real pilot parity cycle.")
    _add_work_dir(p_par)
    p_par.add_argument("--reconcile-config", type=Path, required=True)
    p_par.add_argument("--dbt-dir", type=Path, required=True)
    p_par.add_argument("--ir-dir", type=Path, required=True)
    p_par.add_argument("--profiles-dir", type=Path, required=True)
    p_par.add_argument("--target", required=True)
    p_par.add_argument("--select", required=True)
    p_par.add_argument("--cycle-id", required=True)
    p_par.add_argument("--confirm-build", action="store_true")
    p_par.add_argument("--state-db", type=Path, default=None)

    p_rep = sub.add_parser("report", help="Exit 0 only when acceptance gates all PASS.")
    _add_work_dir(p_rep)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    skill_dir: Path | None = None,
    subprocess_runner: SubprocessRunner | None = None,
) -> int:
    try:
        ctx = load_skill_context(skill_dir)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    parser = build_parser(ctx.skill_dir / ".site-acceptance")
    args = parser.parse_args(argv)
    for attr in (
        "work_dir",
        "reconcile_config",
        "dbt_dir",
        "ir_dir",
        "profiles_dir",
        "state_db",
    ):
        val = getattr(args, attr, None)
        if val is not None:
            setattr(args, attr, val.resolve())
    runner = subprocess_runner or _default_runner
    if args.command == "preflight":
        return _cmd_preflight(ctx, args, runner)
    if args.command == "gateway-record":
        return _cmd_gateway_record(ctx, args)
    if args.command == "gateway-accept":
        return _cmd_gateway_accept(ctx, args, runner)
    if args.command == "oracle-smoke":
        return _cmd_oracle_smoke(ctx, args, runner)
    if args.command == "oracle-parity":
        return _cmd_oracle_parity(ctx, args, runner)
    return _cmd_report(ctx, args)


if __name__ == "__main__":
    raise SystemExit(main())
