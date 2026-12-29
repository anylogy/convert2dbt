"""Local SQLite state ledger (.inf2dbt/state.db) for idempotent, resumable runs."""

from __future__ import annotations

import hashlib
import hmac
import importlib.metadata
import json
import os
import secrets
import sqlite3
import subprocess
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import yaml

from inf2dbt.core.coverage import summarize_coverage
from inf2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    TOOL_NAME,
    SignatureError,
    TrustAnchor,
    canonical_payload,
    load_trust_anchor,
    text_sha256,
    verify_signature,
)
from inf2dbt.core.naming import stable_stem
from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from inf2dbt.models.config import ReconcileConfig
from inf2dbt.models.diagnostics import ConversionDiagnostic, ConversionResult
from inf2dbt.models.ir import ComplexityAssessment
from inf2dbt.models.proposal import HierarchyProposal

_SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA busy_timeout = 30000;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    command TEXT NOT NULL,
    cli_args_json TEXT NOT NULL DEFAULT '{}',
    target_dialect TEXT,
    dbt_version TEXT,
    prompt_version TEXT,
    prompt_hash TEXT,
    model_name TEXT,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    latency_ms INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'RUNNING'
);

CREATE TABLE IF NOT EXISTS source_artifacts (
    run_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    source_path TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    detected_encoding TEXT NOT NULL,
    object_type TEXT NOT NULL,
    folder_name TEXT NOT NULL,
    object_name TEXT NOT NULL,
    ir_path TEXT,
    token_estimate INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, artifact_id),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS assessments (
    run_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    mapping_name TEXT NOT NULL,
    folder_name TEXT NOT NULL,
    activity_status TEXT NOT NULL,
    complexity_tier TEXT NOT NULL,
    triggers_json TEXT NOT NULL,
    route TEXT NOT NULL,
    token_estimate INTEGER NOT NULL DEFAULT 0,
    metrics_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, artifact_id),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS proposals (
    run_id TEXT NOT NULL,
    proposal_id TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    proposal_json TEXT NOT NULL,
    approval_status TEXT NOT NULL DEFAULT 'PROPOSED',
    approved_by TEXT,
    approved_at TEXT,
    approval_note TEXT,
    approval_run_id TEXT,
    proposal_path TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (run_id, proposal_id),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS conversions (
    run_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    engine_name TEXT NOT NULL,
    emitted_files_json TEXT NOT NULL DEFAULT '[]',
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    latency_ms INTEGER NOT NULL DEFAULT 0,
    model_name TEXT,
    prompt_version TEXT,
    prompt_hash TEXT,
    status TEXT NOT NULL,
    dbt_dir TEXT,
    approval_sha256 TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, artifact_id, attempt),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS diagnostics (
    diagnostic_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    code TEXT NOT NULL,
    kind TEXT NOT NULL,
    severity TEXT NOT NULL,
    source_artifact TEXT NOT NULL,
    node_name TEXT,
    target_path TEXT,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS reconciliations (
    run_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    tier TEXT NOT NULL,
    schema_match INTEGER NOT NULL DEFAULT 0,
    source_row_count INTEGER,
    target_row_count INTEGER,
    hash_mismatch_count INTEGER,
    aggregate_deltas_json TEXT NOT NULL DEFAULT '{}',
    sample_diffs_json TEXT NOT NULL DEFAULT '[]',
    dual_run_cycles INTEGER NOT NULL DEFAULT 0,
    dual_run_cycles_required INTEGER,
    verdict TEXT NOT NULL,
    created_at TEXT NOT NULL,
    cycle_id TEXT,
    cycle_window TEXT,
    data_fingerprint TEXT,
    expected_empty INTEGER NOT NULL DEFAULT 0,
    evidence_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id, model_name, tier),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS reconcile_configs (
    run_id TEXT PRIMARY KEY,
    config_path TEXT,
    config_sha256 TEXT NOT NULL,
    config_json TEXT NOT NULL,
    cycle_id TEXT,
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS gate_verdicts (
    run_id TEXT NOT NULL,
    command TEXT NOT NULL,
    subject TEXT NOT NULL,
    gate TEXT NOT NULL,
    verdict TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}',
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (run_id, subject, gate),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS decisions (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    payload TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    signature TEXT NOT NULL,
    principal TEXT NOT NULL,
    run_id TEXT,
    recorded_at TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS run_evidence (
    run_id TEXT PRIMARY KEY,
    command TEXT NOT NULL,
    dbt_dir TEXT NOT NULL,
    files_json TEXT NOT NULL DEFAULT '{}',
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);
"""

_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_runs_command_started ON runs(command, started_at);
CREATE INDEX IF NOT EXISTS idx_runs_started ON runs(started_at);
CREATE INDEX IF NOT EXISTS idx_source_artifacts_artifact ON source_artifacts(artifact_id);
CREATE INDEX IF NOT EXISTS idx_assessments_run_route ON assessments(run_id, route);
CREATE INDEX IF NOT EXISTS idx_proposals_proposal_id ON proposals(proposal_id);
CREATE INDEX IF NOT EXISTS idx_proposals_approval_run ON proposals(approval_run_id);
CREATE INDEX IF NOT EXISTS idx_conversions_artifact ON conversions(artifact_id);
CREATE INDEX IF NOT EXISTS idx_conversions_artifact_created
    ON conversions(artifact_id, created_at, attempt);
CREATE INDEX IF NOT EXISTS idx_diagnostics_run_sev ON diagnostics(run_id, severity);
CREATE INDEX IF NOT EXISTS idx_diagnostics_sev ON diagnostics(severity);
CREATE INDEX IF NOT EXISTS idx_reconciliations_model ON reconciliations(model_name);
CREATE INDEX IF NOT EXISTS idx_reconciliations_model_tier_created
    ON reconciliations(model_name, tier, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_gate_verdicts_run_cmd ON gate_verdicts(run_id, command);
CREATE INDEX IF NOT EXISTS idx_gate_verdicts_cmd_subj_gate
    ON gate_verdicts(command, subject, gate, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_decisions_kind_payload ON decisions(kind, payload_sha256);
CREATE INDEX IF NOT EXISTS idx_run_evidence_dir ON run_evidence(dbt_dir, command);
"""


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _clean_cycle_text(value: str | None) -> str | None:
    text = (value or "").strip()
    return text or None


SIGNOFF_REQUIRED_TIERS: tuple[str, ...] = ("schema", "count", "row", "data")
SIGNOFF_PASSING_VERDICTS: frozenset[str] = frozenset({"PASS"})
DEFAULT_REQUIRED_CYCLES = 2
ALLOWED_CONVERSION_STATUSES: frozenset[str] = frozenset(
    {"CONVERTED", "PARTIAL", "FAILED", "SKIPPED"}
)
ALLOWED_APPROVAL_STATUSES: frozenset[str] = frozenset({"APPROVED", "MODIFIED"})
ALLOWED_FINAL_RUN_STATUSES: frozenset[str] = frozenset({"COMPLETED", "FAILED"})
SQLITE_BUSY_TIMEOUT_MS = 30_000
PII_HASH_KEY_ENV = "INF2DBT_PII_HASH_KEY"
_PROCESS_PII_KEY = secrets.token_bytes(32)
_DBT_VERSION_CACHE: dict[tuple[str, int, int, bool], str | None] = {}
_PROMPT_META_CACHE: dict[tuple[tuple[str, int, int], ...], tuple[str | None, str | None]] = {}

SignOffStatus = Literal["VERIFIED", "INVALIDATED", "NOT_VERIFIED"]


def clear_provenance_caches() -> None:
    """Clear in-process caches for dbt version and prompt pack provenance lookups."""
    _DBT_VERSION_CACHE.clear()
    _PROMPT_META_CACHE.clear()


def _resolve_prompts_dir() -> Path:
    repo_dir = Path(__file__).resolve().parents[3] / "assets" / "prompts"
    if repo_dir.is_dir():
        return repo_dir
    pkg_dir = Path(__file__).resolve().parents[1] / "_assets" / "prompts"
    if pkg_dir.is_dir():
        return pkg_dir
    return repo_dir


def prompt_pack_metadata(
    pack_names: Sequence[str] | None = None,
    *,
    prompts_dir: Path | None = None,
) -> tuple[str | None, str | None]:
    """Return (prompt_version, sha256_hash) across the bundled or named prompt pack files."""
    base = prompts_dir if prompts_dir is not None else _resolve_prompts_dir()
    if not base.is_dir():
        return None, None

    if pack_names is None:
        files = sorted(
            p for p in base.iterdir() if p.is_file() and p.suffix.lower() in (".yml", ".yaml")
        )
    else:
        picked: dict[str, Path] = {}
        for raw_name in pack_names:
            clean = raw_name.strip()
            if not clean:
                continue
            cand = base / (clean if clean.endswith((".yml", ".yaml")) else f"{clean}.yml")
            if cand.is_file():
                picked[cand.name] = cand
        files = [picked[k] for k in sorted(picked)]

    if not files:
        return None, None

    cache_key: list[tuple[str, int, int]] = []
    for p in files:
        st = p.stat()
        cache_key.append((str(p), st.st_mtime_ns, st.st_size))
    key_tuple = tuple(cache_key)
    if key_tuple in _PROMPT_META_CACHE:
        return _PROMPT_META_CACHE[key_tuple]

    digest = hashlib.sha256()
    per_file_versions: list[tuple[str, str]] = []
    for p in files:
        raw_bytes = p.read_bytes()
        digest.update(p.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(raw_bytes)
        digest.update(b"\0")
        try:
            doc = load_yaml_strict(raw_bytes.decode("utf-8")) or {}
        except (UnicodeDecodeError, yaml.YAMLError, DuplicateKeyError):
            doc = {}
        if isinstance(doc, dict):
            ver = doc.get("prompt_version") or doc.get("version")
            if ver is not None and str(ver).strip():
                per_file_versions.append((p.stem, str(ver).strip()))

    unique_versions = list(dict.fromkeys(v for _, v in per_file_versions))
    if len(unique_versions) == 1:
        version_str: str | None = unique_versions[0]
    elif len(unique_versions) > 1:
        version_str = ",".join(f"{stem}={ver}" for stem, ver in per_file_versions)
    else:
        version_str = None

    result = (version_str, digest.hexdigest())
    _PROMPT_META_CACHE[key_tuple] = result
    return result


def _dbt_version_from_venv(exec_path: str) -> str | None:
    """Read dbt-core Version from a Python venv's dist-info METADATA without spawning dbt."""
    path = Path(exec_path)
    prefixes: list[Path] = []
    for candidate in (path, path.resolve()):
        parent = candidate.parent.parent
        if parent not in prefixes:
            prefixes.append(parent)
    try:
        with path.open("rb") as fh:
            first_line = fh.readline(512)
        if first_line.startswith(b"#!"):
            shebang = first_line[2:].decode("utf-8", errors="ignore").strip().split()
            if shebang:
                interp = Path(shebang[0])
                if interp.name == "env" and len(shebang) > 1:
                    interp = Path(shebang[1])
                for cand in (interp.parent.parent, interp.resolve().parent.parent):
                    if cand not in prefixes:
                        prefixes.append(cand)
    except OSError:
        pass

    patterns = (
        "lib/python*/site-packages/dbt_core-*.dist-info/METADATA",
        "Lib/site-packages/dbt_core-*.dist-info/METADATA",
    )
    for prefix in prefixes:
        if not prefix.is_dir():
            continue
        for pat in patterns:
            for meta in sorted(prefix.glob(pat)):
                try:
                    for line in meta.read_text(encoding="utf-8", errors="ignore").splitlines():
                        if line.startswith("Version:"):
                            ver = line.split(":", 1)[1].strip()
                            if ver:
                                return ver
                        elif not line.strip():
                            break
                except OSError:
                    continue
    return None


def detect_dbt_version(
    dbt_executable: str | None = None,
    *,
    allow_subprocess: bool = True,
) -> str | None:
    """Detect installed dbt-core version offline (dist-info first, subprocess fallback)."""
    from inf2dbt.validate.dbt_executable import (
        find_dbt_executable,
        parse_dbt_version,
        subprocess_env,
    )

    exec_path = find_dbt_executable(dbt_executable)
    if exec_path is not None:
        try:
            st = os.stat(exec_path)
            cache_key = (os.path.realpath(exec_path), st.st_mtime_ns, st.st_size, allow_subprocess)
        except OSError:
            cache_key = None

        if cache_key is not None and cache_key in _DBT_VERSION_CACHE:
            return _DBT_VERSION_CACHE[cache_key]
        if cache_key is not None and not allow_subprocess:
            sub_key = (cache_key[0], cache_key[1], cache_key[2], True)
            if sub_key in _DBT_VERSION_CACHE and _DBT_VERSION_CACHE[sub_key] is not None:
                return _DBT_VERSION_CACHE[sub_key]

        version = _dbt_version_from_venv(exec_path)
        if version is None and allow_subprocess:
            try:
                proc = subprocess.run(
                    [exec_path, "--version"],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=15.0,
                    env=subprocess_env(),
                )
                parsed = parse_dbt_version((proc.stdout or "") + "\n" + (proc.stderr or ""))
                if parsed is not None:
                    version = ".".join(str(v) for v in parsed)
            except (OSError, subprocess.SubprocessError):
                version = None

        if cache_key is not None:
            _DBT_VERSION_CACHE[cache_key] = version
            if version is not None:
                _DBT_VERSION_CACHE[(cache_key[0], cache_key[1], cache_key[2], False)] = version
                _DBT_VERSION_CACHE[(cache_key[0], cache_key[1], cache_key[2], True)] = version
        if version is not None:
            return version

    try:
        return importlib.metadata.version("dbt-core")
    except importlib.metadata.PackageNotFoundError:
        return None


def mask_value(value: Any) -> str | None:
    """Keyed hash of a sample value (HMAC-SHA256, 12 hex) so raw PII never reaches the ledger."""
    if value is None:
        return None
    key_raw = os.environ.get(PII_HASH_KEY_ENV)
    key = key_raw.encode("utf-8") if key_raw else _PROCESS_PII_KEY
    digest = hmac.new(key, str(value).encode("utf-8"), hashlib.sha256).hexdigest()
    return f"h:{digest[:12]}"


def _mask_sample_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, list):
        return [_mask_sample_value(v) for v in value]
    if isinstance(value, dict):
        return {k: _mask_sample_value(v) for k, v in value.items()}
    return mask_value(value)


def mask_diff_line(line: str) -> str:
    """Mask a reladiff diff row while preserving its leading diff marker (-, +, !)."""
    stripped = line.lstrip()
    if stripped.startswith(("-", "+", "!")):
        return f"{stripped[0]} {mask_value(stripped[1:].strip())}"
    return mask_value(line) or ""


def mask_sample_diffs(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return a copy of reconcile sample diff rows with every data value masked."""
    masked: list[dict[str, Any]] = []
    for row in samples:
        if not isinstance(row, dict):
            masked.append({"value": _mask_sample_value(row)})
            continue
        out: dict[str, Any] = {}
        has_row_hash = "row_hash" in row or "_row_hash" in row
        for k, v in row.items():
            if k in ("_diff_status", "diff_kind", "row_hash", "_row_hash"):
                out[k] = v
            elif k in ("source_count", "target_count") and has_row_hash and isinstance(v, int):
                out[k] = v
            elif k == "sign" and "row" in row:
                out[k] = v
            elif k == "line" and isinstance(v, str):
                out[k] = mask_diff_line(v)
            elif k == "column_diffs" and isinstance(v, dict):
                out[k] = {
                    col: (
                        {side: _mask_sample_value(val) for side, val in pair.items()}
                        if isinstance(pair, dict)
                        else _mask_sample_value(pair)
                    )
                    for col, pair in v.items()
                }
            else:
                out[k] = _mask_sample_value(v)
        masked.append(out)
    return masked


@dataclass(frozen=True)
class SignOffCheck:
    """Result of checking whether one model may be signed off as VERIFIED."""

    model_name: str
    eligible: bool
    reasons: list[str] = field(default_factory=list)
    reconcile_run_ids: list[str] = field(default_factory=list)
    validation_run_id: str | None = None
    conversion_run_id: str | None = None
    required_cycles: int = DEFAULT_REQUIRED_CYCLES
    passing_cycles: int = 0
    dbt_dir: str | None = None
    target_dialect: str | None = None
    conversion_run_ids: list[str] = field(default_factory=list)
    approvals: list[dict[str, str]] = field(default_factory=list)
    files: dict[str, str] = field(default_factory=dict)
    reconcile_config_sha256: str | None = None
    reconcile_config_stored_in: dict[str, Any] | None = None

    def manifest(self) -> dict[str, Any]:
        """The per-model part of the sign-off request a person signs (#75)."""
        return {
            "model": self.model_name,
            "dbt_dir": self.dbt_dir,
            "target_dialect": self.target_dialect,
            "conversion_run_ids": list(self.conversion_run_ids),
            "approvals": list(self.approvals),
            "validation_run_id": self.validation_run_id,
            "reconcile_run_ids": list(self.reconcile_run_ids),
            "reconcile_config_sha256": self.reconcile_config_sha256,
            "reconcile_config_stored_in": self.reconcile_config_stored_in,
            "required_cycles": self.required_cycles,
            "files": [{"path": k, "sha256": v} for k, v in sorted(self.files.items())],
        }


@dataclass(frozen=True)
class SignOffRequest:
    """The exact text a person signs to sign off a batch of models."""

    text: str
    sha256: str
    checks: list[SignOffCheck]


@dataclass(frozen=True)
class _ModelBinding:
    """The conversion a model's sign-off is bound to: dbt dir, dialect, approvals, files."""

    dbt_dir: str
    target_dialect: str | None
    conversion_run_ids: list[str]
    conv_seq: int
    approvals: list[dict[str, str]]
    files: dict[str, str]


GENESIS_HASH = "0" * 64
DECISION_KINDS: dict[str, str] = {"approval": APPROVAL_NAMESPACE, "signoff": SIGNOFF_NAMESPACE}


def file_sha256(path: Path) -> str | None:
    """SHA-256 of a file's bytes, or None when it does not exist."""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
        return None


def _relative_to_dir(base: str | Path, path: str) -> str:
    """``path`` relative to ``base`` when it lies inside it; other paths stay as recorded."""
    candidate = Path(path)
    if not candidate.is_absolute():
        return candidate.as_posix()
    try:
        return candidate.relative_to(Path(base)).as_posix()
    except ValueError:
        return candidate.as_posix()


def hash_relative_files(root: Path, rel_paths: Sequence[str]) -> dict[str, str | None]:
    """Current SHA-256 of each relative path under ``root`` (None when missing)."""
    base = Path(root).expanduser().resolve()
    return {rel: file_sha256(base / rel) for rel in sorted(set(rel_paths))}


def _decision_row_hash(row: dict[str, Any]) -> str:
    material = [
        int(row["seq"]),
        str(row["kind"]),
        str(row["subject"]),
        str(row["payload_sha256"]),
        text_sha256(str(row["signature"])),
        str(row["principal"]),
        row["run_id"],
        str(row["recorded_at"]),
        str(row["prev_hash"]),
    ]
    return text_sha256(json.dumps(material, separators=(",", ":"), ensure_ascii=True))


def _conversion_target_models(files: Sequence[str], artifact_id: str) -> list[str]:
    """Target dbt model names owned by a conversion artifact."""
    sql_paths = [Path(f) for f in files if Path(f).suffix.lower() == ".sql"]
    targets = [p.stem for p in sql_paths if "marts" in p.parts or "snapshots" in p.parts]
    if not targets:
        targets = [p.stem for p in sql_paths if "staging" not in p.parts]
    if not targets:
        targets = [p.stem for p in sql_paths]
    if not targets:
        targets = [artifact_id.rsplit("/", 1)[-1].split("@", 1)[0]]
    return list(dict.fromkeys(targets))


class LedgerIntegrityError(ValueError):
    """The decision hash chain shows an edited, removed or inserted row."""


class SignOffRefusedError(ValueError):
    """Raised by StateLedger.sign_off when at least one model fails a sign-off gate."""

    def __init__(self, checks: list[SignOffCheck]) -> None:
        self.checks = checks
        lines = [
            f"{c.model_name}: {'; '.join(c.reasons)}" for c in checks if not c.eligible
        ]
        super().__init__("Sign-off refused (nothing recorded). " + " | ".join(lines))


class StateLedger:
    """SQLite-backed local provenance and migration state ledger."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path.expanduser().resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=SQLITE_BUSY_TIMEOUT_MS / 1000.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS};")
        self._conn.execute("PRAGMA journal_mode = WAL;")
        self._conn.execute("PRAGMA foreign_keys = ON;")
        self._run_starts: dict[str, float] = {}
        self._trust: TrustAnchor | SignatureError | None = None
        self._decision_cache: dict[str, tuple[str | None, str | None]] = {}
        self._conn.executescript(_SCHEMA_SQL)
        self._ensure_columns(
            "runs",
            (
                ("dbt_version", "TEXT"),
                ("prompt_version", "TEXT"),
                ("prompt_hash", "TEXT"),
                ("model_name", "TEXT"),
                ("input_tokens", "INTEGER NOT NULL DEFAULT 0"),
                ("output_tokens", "INTEGER NOT NULL DEFAULT 0"),
                ("latency_ms", "INTEGER NOT NULL DEFAULT 0"),
                ("finished_at", "TEXT"),
                ("status", "TEXT NOT NULL DEFAULT 'RUNNING'"),
            ),
        )
        self._ensure_columns(
            "proposals",
            (
                ("approved_by", "TEXT"),
                ("approved_at", "TEXT"),
                ("approval_note", "TEXT"),
                ("approval_run_id", "TEXT"),
                ("proposal_path", "TEXT"),
            ),
        )
        self._ensure_columns(
            "conversions",
            (
                ("model_name", "TEXT"),
                ("prompt_version", "TEXT"),
                ("prompt_hash", "TEXT"),
                ("dbt_dir", "TEXT"),
                ("approval_sha256", "TEXT"),
            ),
        )
        self._ensure_columns(
            "reconciliations",
            (
                ("sample_diffs_json", "TEXT NOT NULL DEFAULT '[]'"),
                ("dual_run_cycles_required", "INTEGER"),
                ("cycle_id", "TEXT"),
                ("cycle_window", "TEXT"),
                ("data_fingerprint", "TEXT"),
                ("expected_empty", "INTEGER NOT NULL DEFAULT 0"),
                ("evidence_json", "TEXT NOT NULL DEFAULT '{}'"),
            ),
        )
        self._conn.executescript(_INDEX_SQL)
        self._conn.commit()

    def _ensure_columns(self, table: str, specs: Sequence[tuple[str, str]]) -> None:
        existing = {
            row["name"]
            for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        for col_name, col_def in specs:
            if col_name not in existing:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> StateLedger:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None and self._run_starts:
            for active_run_id in list(self._run_starts):
                try:
                    self.finish_run(active_run_id, status="FAILED")
                except sqlite3.Error:
                    pass
        self.close()

    def start_run(
        self,
        command: str,
        *,
        cli_args: dict[str, Any] | None = None,
        target_dialect: str | None = None,
        dbt_version: str | None = None,
        prompt_version: str | None = None,
        prompt_hash: str | None = None,
        model_name: str | None = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        latency_ms: int = 0,
        run_id: str | None = None,
    ) -> str:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        eff_dbt = dbt_version if dbt_version is not None else detect_dbt_version(
            allow_subprocess=False
        )
        eff_pver = prompt_version
        eff_phash = prompt_hash
        if eff_pver is None or eff_phash is None:
            def_pver, def_phash = prompt_pack_metadata()
            if eff_pver is None:
                eff_pver = def_pver
            if eff_phash is None:
                eff_phash = def_phash
        self._run_starts[rid] = time.monotonic()
        self._conn.execute(
            """
            INSERT INTO runs (
                run_id, command, cli_args_json, target_dialect, dbt_version,
                prompt_version, prompt_hash, model_name, input_tokens,
                output_tokens, latency_ms, started_at, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RUNNING')
            """,
            (
                rid,
                command,
                json.dumps(cli_args or {}, default=str, sort_keys=True),
                target_dialect,
                eff_dbt,
                eff_pver,
                eff_phash,
                model_name,
                max(0, int(input_tokens)),
                max(0, int(output_tokens)),
                max(0, int(latency_ms)),
                _utc_now(),
            ),
        )
        self._conn.commit()
        return rid

    def finish_run(
        self,
        run_id: str,
        *,
        status: str = "COMPLETED",
        dbt_version: str | None = None,
        prompt_version: str | None = None,
        prompt_hash: str | None = None,
        model_name: str | None = None,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        latency_ms: int | None = None,
    ) -> None:
        status_norm = status.strip().upper()
        if status_norm not in ALLOWED_FINAL_RUN_STATUSES:
            raise ValueError(
                f"Unsupported final run status {status!r}; expected one of "
                f"{sorted(ALLOWED_FINAL_RUN_STATUSES)}."
            )
        started_mono = self._run_starts.pop(run_id, None)
        row = self._conn.execute(
            """
            SELECT dbt_version, prompt_version, prompt_hash, model_name,
                   input_tokens, output_tokens, latency_ms
            FROM runs WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()
        cur_in = int(row["input_tokens"] or 0) if row is not None else 0
        cur_out = int(row["output_tokens"] or 0) if row is not None else 0
        cur_lat = int(row["latency_ms"] or 0) if row is not None else 0

        if input_tokens is None or output_tokens is None:
            agg = self._conn.execute(
                """
                SELECT COALESCE(SUM(input_tokens), 0) AS in_tok,
                       COALESCE(SUM(output_tokens), 0) AS out_tok
                FROM conversions WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
            agg_in = int(agg["in_tok"] or 0) if agg is not None else 0
            agg_out = int(agg["out_tok"] or 0) if agg is not None else 0
        else:
            agg_in, agg_out = 0, 0

        eff_in = max(0, int(input_tokens)) if input_tokens is not None else (cur_in or agg_in)
        eff_out = max(0, int(output_tokens)) if output_tokens is not None else (cur_out or agg_out)
        if latency_ms is not None:
            eff_lat = max(0, int(latency_ms))
        elif started_mono is not None:
            eff_lat = max(0, int((time.monotonic() - started_mono) * 1000))
        else:
            eff_lat = cur_lat

        self._conn.execute(
            """
            UPDATE runs
            SET finished_at = ?,
                status = ?,
                dbt_version = COALESCE(?, dbt_version),
                prompt_version = COALESCE(?, prompt_version),
                prompt_hash = COALESCE(?, prompt_hash),
                model_name = COALESCE(?, model_name),
                input_tokens = ?,
                output_tokens = ?,
                latency_ms = ?
            WHERE run_id = ?
            """,
            (
                _utc_now(),
                status_norm,
                dbt_version,
                prompt_version,
                prompt_hash,
                model_name,
                eff_in,
                eff_out,
                eff_lat,
                run_id,
            ),
        )
        self._conn.commit()

    def record_source_artifact(
        self,
        run_id: str,
        *,
        artifact_id: str,
        source_path: str,
        sha256: str,
        detected_encoding: str,
        object_type: str,
        folder_name: str,
        object_name: str,
        ir_path: str | None = None,
        token_estimate: int = 0,
    ) -> None:
        self._conn.execute(
            """
            INSERT OR REPLACE INTO source_artifacts (
                run_id, artifact_id, source_path, sha256, detected_encoding,
                object_type, folder_name, object_name, ir_path, token_estimate, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                artifact_id,
                source_path,
                sha256,
                detected_encoding,
                object_type,
                folder_name,
                object_name,
                ir_path,
                token_estimate,
                _utc_now(),
            ),
        )
        self._conn.commit()

    def record_assessment(self, run_id: str, assessment: ComplexityAssessment) -> None:
        self._conn.execute(
            """
            INSERT OR REPLACE INTO assessments (
                run_id, artifact_id, mapping_name, folder_name, activity_status,
                complexity_tier, triggers_json, route, token_estimate, metrics_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                assessment.artifact_id,
                assessment.mapping_name,
                assessment.folder_name,
                assessment.activity_status,
                assessment.complexity,
                json.dumps(assessment.triggers),
                assessment.route,
                assessment.token_estimate,
                assessment.metrics.model_dump_json(),
                _utc_now(),
            ),
        )
        self._conn.commit()

    def record_diagnostics(
        self,
        run_id: str,
        diagnostics: list[ConversionDiagnostic],
    ) -> None:
        if not diagnostics:
            return
        now = _utc_now()
        self._conn.executemany(
            """
            INSERT INTO diagnostics (
                run_id, code, kind, severity, source_artifact,
                node_name, target_path, message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    d.code,
                    d.kind.value,
                    d.severity.value,
                    d.source_artifact,
                    d.node_name,
                    str(d.target_path) if d.target_path else None,
                    d.message,
                    now,
                )
                for d in diagnostics
            ],
        )
        if any(d.severity.value == "ERROR" for d in diagnostics):
            run_row = self._conn.execute(
                "SELECT command FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run_row is not None and run_row["command"] == "reconcile":
                models = [
                    r["model_name"]
                    for r in self._conn.execute(
                        "SELECT DISTINCT model_name FROM reconciliations WHERE run_id = ?",
                        (run_id,),
                    ).fetchall()
                ]
                for model_name in models:
                    cycles = self.consecutive_passing_cycles(model_name)
                    self._conn.execute(
                        "UPDATE reconciliations SET dual_run_cycles = ? "
                        "WHERE run_id = ? AND model_name = ?",
                        (cycles, run_id, model_name),
                    )
                    if cycles == 0:
                        self._revert_verified_conversions_for_model(model_name)
        self._conn.commit()

    def record_gate_verdict(
        self,
        run_id: str,
        *,
        command: str,
        subject: str,
        gate: str,
        verdict: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Store one gate verdict (PASS / FAIL / NOT_RUN / SKIPPED) for a validate run."""
        self._conn.execute(
            """
            INSERT OR REPLACE INTO gate_verdicts (
                run_id, command, subject, gate, verdict, details_json, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                command,
                subject,
                gate,
                verdict,
                json.dumps(details or {}, default=str, sort_keys=True),
                _utc_now(),
            ),
        )
        self._conn.commit()

    def latest_gate_verdicts(self, command: str = "validate") -> list[dict[str, Any]]:
        """Latest verdict per (subject, gate) for one command."""
        rows = self._conn.execute(
            """
            WITH ranked AS (
                SELECT subject, gate, verdict, run_id, recorded_at,
                       ROW_NUMBER() OVER (
                           PARTITION BY subject, gate
                           ORDER BY recorded_at DESC, rowid DESC
                       ) AS rn
                FROM gate_verdicts
                WHERE command = ?
            )
            SELECT subject, gate, verdict, run_id, recorded_at
            FROM ranked
            WHERE rn = 1
            ORDER BY subject, gate
            """,
            (command,),
        ).fetchall()
        return [dict(r) for r in rows]

    def validation_gate_verdicts(self, run_id: str) -> dict[str, str]:
        """All recorded gate verdicts for one validate run."""
        rows = self._conn.execute(
            """
            SELECT gate, verdict FROM gate_verdicts
            WHERE command = 'validate' AND run_id = ?
            ORDER BY rowid ASC
            """,
            (run_id,),
        ).fetchall()
        return {str(r["gate"]): str(r["verdict"]) for r in rows}

    def record_proposal(
        self,
        run_id: str,
        proposal: HierarchyProposal,
        *,
        proposal_id: str | None = None,
        proposal_path: str | None = None,
        approved_by: str | None = None,
        approved_at: str | None = None,
        approval_note: str | None = None,
        approval_run_id: str | None = None,
    ) -> str:
        default_pid = (
            f"prop_{stable_stem(proposal.folder_name, proposal.workflow_name)}"
            if proposal.folder_name
            else f"prop_{proposal.workflow_name}"
        )
        pid = proposal_id or proposal.proposal_id or default_pid
        now = _utc_now()
        approver = (approved_by or "").strip() or None
        eff_approved_at = approved_at
        eff_approval_run = approval_run_id
        if proposal.approval_status in ALLOWED_APPROVAL_STATUSES:
            if eff_approved_at is None:
                eff_approved_at = now
            if eff_approval_run is None:
                eff_approval_run = run_id
        self._conn.execute(
            """
            INSERT OR REPLACE INTO proposals (
                run_id, proposal_id, workflow_name, proposal_json,
                approval_status, approved_by, approved_at, approval_note,
                approval_run_id, proposal_path, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                pid,
                proposal.workflow_name,
                proposal.model_dump_json(),
                proposal.approval_status,
                approver,
                eff_approved_at,
                approval_note,
                eff_approval_run,
                proposal_path,
                now,
                now,
            ),
        )
        self._conn.commit()
        return pid

    def record_proposal_approval(
        self,
        proposal_id: str,
        *,
        approval_status: str = "APPROVED",
        approved_by: str | None = None,
        approved_at: str | None = None,
        approval_note: str | None = None,
        approval_run_id: str | None = None,
        proposal: HierarchyProposal | None = None,
        proposal_path: str | None = None,
        require_approver: bool = False,
        preserve_existing_approver: bool = False,
    ) -> dict[str, Any]:
        """Record proposal approval status and approver on the latest proposal row."""
        status_norm = approval_status.strip().upper()
        if status_norm not in ALLOWED_APPROVAL_STATUSES:
            raise ValueError(
                f"Unsupported proposal approval status '{approval_status}'; "
                f"expected one of {sorted(ALLOWED_APPROVAL_STATUSES)}."
            )
        approver = (approved_by or "").strip() or None
        if require_approver and not approver:
            raise ValueError("approved_by must name the person approving the proposal.")

        now = _utc_now()
        existing = self._conn.execute(
            "SELECT * FROM proposals WHERE proposal_id = ? ORDER BY rowid DESC LIMIT 1",
            (proposal_id,),
        ).fetchone()

        if existing is not None:
            same_approved = existing["approval_status"] == status_norm
            if preserve_existing_approver:
                eff_by = approver if approver is not None else existing["approved_by"]
                existing_at = existing["approved_at"]
                eff_at = (
                    approved_at
                    if approved_at is not None
                    else (existing_at if same_approved and existing_at else now)
                )
                eff_note = (
                    approval_note if approval_note is not None else existing["approval_note"]
                )
                eff_app_run = (
                    existing["approval_run_id"]
                    if same_approved and existing["approval_run_id"]
                    else (approval_run_id or existing["approval_run_id"])
                )
            else:
                eff_by = approver if approver is not None else existing["approved_by"]
                eff_at = approved_at or now
                eff_note = (
                    approval_note if approval_note is not None else existing["approval_note"]
                )
                eff_app_run = approval_run_id or existing["approval_run_id"]

            eff_json = (
                proposal.model_copy(update={"approval_status": status_norm}).model_dump_json()
                if proposal is not None
                else existing["proposal_json"]
            )
            eff_wf = proposal.workflow_name if proposal is not None else existing["workflow_name"]
            eff_path = proposal_path if proposal_path is not None else existing["proposal_path"]
            self._conn.execute(
                """
                UPDATE proposals
                SET workflow_name = ?,
                    proposal_json = ?,
                    approval_status = ?,
                    approved_by = ?,
                    approved_at = ?,
                    approval_note = ?,
                    approval_run_id = ?,
                    proposal_path = ?,
                    updated_at = ?
                WHERE run_id = ? AND proposal_id = ?
                """,
                (
                    eff_wf,
                    eff_json,
                    status_norm,
                    eff_by,
                    eff_at,
                    eff_note,
                    eff_app_run,
                    eff_path,
                    now,
                    existing["run_id"],
                    proposal_id,
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM proposals WHERE run_id = ? AND proposal_id = ?",
                (existing["run_id"], proposal_id),
            ).fetchone()
            return dict(row) if row is not None else {}

        if not approval_run_id:
            raise ValueError(
                f"Proposal '{proposal_id}' is not in the ledger and no approval_run_id was given."
            )
        eff_wf = proposal.workflow_name if proposal is not None else proposal_id
        eff_json = (
            proposal.model_copy(update={"approval_status": status_norm}).model_dump_json()
            if proposal is not None
            else json.dumps({"proposal_id": proposal_id, "approval_status": status_norm})
        )
        eff_at = approved_at or now
        self._conn.execute(
            """
            INSERT OR REPLACE INTO proposals (
                run_id, proposal_id, workflow_name, proposal_json,
                approval_status, approved_by, approved_at, approval_note,
                approval_run_id, proposal_path, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                approval_run_id,
                proposal_id,
                eff_wf,
                eff_json,
                status_norm,
                approver,
                eff_at,
                approval_note,
                approval_run_id,
                proposal_path,
                now,
                now,
            ),
        )
        self._conn.commit()
        row = self._conn.execute(
            "SELECT * FROM proposals WHERE run_id = ? AND proposal_id = ?",
            (approval_run_id, proposal_id),
        ).fetchone()
        return dict(row) if row is not None else {}

    def record_conversion(
        self,
        run_id: str,
        result: ConversionResult,
        *,
        attempt: int = 1,
        input_tokens: int = 0,
        output_tokens: int = 0,
        latency_ms: int = 0,
        model_name: str | None = None,
        prompt_version: str | None = None,
        prompt_hash: str | None = None,
        dbt_dir: str | Path | None = None,
        approval_sha256: str | None = None,
    ) -> None:
        """Record one conversion attempt.

        ``dbt_dir`` is the project the files were written to and ``approval_sha256`` the
        signed approval decision the conversion was made from; sign-off refuses a conversion
        that lacks either (#73, #75).
        """
        if result.status == "VERIFIED":
            raise ValueError(
                "VERIFIED status cannot be recorded directly; use sign_off() after all gates pass."
            )
        if result.status not in ALLOWED_CONVERSION_STATUSES:
            raise ValueError(
                f"Unsupported conversion status '{result.status}'; "
                f"expected one of {sorted(ALLOWED_CONVERSION_STATUSES)}."
            )
        eff_pver = prompt_version
        eff_phash = prompt_hash
        if eff_pver is None or eff_phash is None:
            run_row = self._conn.execute(
                "SELECT prompt_version, prompt_hash FROM runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            if run_row is not None:
                if eff_pver is None:
                    eff_pver = run_row["prompt_version"]
                if eff_phash is None:
                    eff_phash = run_row["prompt_hash"]
        files_json = json.dumps([str(f.relative_path) for f in result.files])
        self._conn.execute(
            """
            INSERT OR REPLACE INTO conversions (
                run_id, artifact_id, attempt, engine_name, emitted_files_json,
                input_tokens, output_tokens, latency_ms, model_name,
                prompt_version, prompt_hash, status, dbt_dir, approval_sha256, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                result.artifact_id,
                max(1, int(attempt)),
                result.engine_name,
                files_json,
                max(0, int(input_tokens)),
                max(0, int(output_tokens)),
                max(0, int(latency_ms)),
                model_name,
                eff_pver,
                eff_phash,
                result.status,
                str(Path(dbt_dir).expanduser().resolve()) if dbt_dir else None,
                approval_sha256,
                _utc_now(),
            ),
        )
        agg = self._conn.execute(
            """
            SELECT COALESCE(SUM(input_tokens), 0) AS in_tok,
                   COALESCE(SUM(output_tokens), 0) AS out_tok
            FROM conversions WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()
        self._conn.execute(
            """
            UPDATE runs
            SET input_tokens = ?,
                output_tokens = ?,
                model_name = COALESCE(model_name, ?),
                prompt_version = COALESCE(prompt_version, ?),
                prompt_hash = COALESCE(prompt_hash, ?)
            WHERE run_id = ?
            """,
            (
                int(agg["in_tok"] or 0) if agg is not None else 0,
                int(agg["out_tok"] or 0) if agg is not None else 0,
                model_name,
                eff_pver,
                eff_phash,
                run_id,
            ),
        )
        self._conn.commit()

    def list_proposals(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self._conn.execute(
                """
                SELECT * FROM proposals
                WHERE run_id = ? OR approval_run_id = ?
                ORDER BY proposal_id
                """,
                (run_id, run_id),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM proposals ORDER BY updated_at DESC, created_at DESC, rowid DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def latest_proposals(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Latest state per proposal_id (or all proposals touched by run_id)."""
        if run_id:
            return self.list_proposals(run_id=run_id)
        rows = self._conn.execute(
            """
            WITH latest AS (
                SELECT MAX(rowid) AS max_rowid
                FROM proposals
                GROUP BY proposal_id
            )
            SELECT p.*
            FROM proposals p
            INNER JOIN latest l ON p.rowid = l.max_rowid
            ORDER BY p.updated_at DESC, p.rowid DESC, p.proposal_id
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def list_conversions(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self._conn.execute(
                "SELECT * FROM conversions WHERE run_id = ? ORDER BY artifact_id, attempt",
                (run_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM conversions ORDER BY created_at DESC, artifact_id, attempt"
            ).fetchall()
        return [dict(r) for r in rows]

    def record_reconciliation(
        self,
        run_id: str,
        *,
        model_name: str,
        tier: str,
        schema_match: bool,
        source_row_count: int | None,
        target_row_count: int | None,
        hash_mismatch_count: int,
        aggregate_deltas: dict[str, float] | None,
        dual_run_cycles: int | None = None,
        verdict: str,
        sample_diffs: list[dict[str, Any]] | None = None,
        store_raw_samples: bool = False,
        samples_masked: bool = False,
        dual_run_cycles_required: int | None = None,
        cycle_id: str | None = None,
        cycle_window: str | None = None,
        data_fingerprint: str | None = None,
        expected_empty: bool = False,
        evidence: dict[str, Any] | None = None,
    ) -> None:
        """Record one tier verdict of one model in a reconcile run.

        cycle_id (business date or batch id) and cycle_window (the partition window compared)
        identify the dual-run cycle the run stands for; a run with neither does not count as
        a cycle. data_fingerprint marks the compared data, so a rerun on unchanged data counts
        as the same cycle. evidence lists the options that narrowed the comparison.
        """
        del dual_run_cycles
        if dual_run_cycles_required is not None and dual_run_cycles_required < 1:
            raise ValueError("dual_run_cycles_required must be at least 1.")
        stored_samples = list(sample_diffs or [])
        if stored_samples and not store_raw_samples and not samples_masked:
            stored_samples = mask_sample_diffs(stored_samples)
        self._conn.execute(
            """
            INSERT OR REPLACE INTO reconciliations (
                run_id, model_name, tier, schema_match, source_row_count,
                target_row_count, hash_mismatch_count, aggregate_deltas_json,
                sample_diffs_json, dual_run_cycles, dual_run_cycles_required,
                verdict, created_at, cycle_id, cycle_window, data_fingerprint,
                expected_empty, evidence_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                model_name,
                tier,
                1 if schema_match else 0,
                source_row_count,
                target_row_count,
                hash_mismatch_count,
                json.dumps(aggregate_deltas or {}, sort_keys=True),
                json.dumps(stored_samples, default=str, sort_keys=True),
                dual_run_cycles_required,
                verdict,
                _utc_now(),
                _clean_cycle_text(cycle_id),
                _clean_cycle_text(cycle_window),
                data_fingerprint,
                1 if expected_empty else 0,
                json.dumps(evidence or {}, default=str, sort_keys=True),
            ),
        )
        cycles = self.consecutive_passing_cycles(model_name)
        self._conn.execute(
            "UPDATE reconciliations SET dual_run_cycles = ? WHERE run_id = ? AND model_name = ?",
            (cycles, run_id, model_name),
        )
        if verdict not in SIGNOFF_PASSING_VERDICTS:
            self._revert_verified_conversions_for_model(model_name)
        self._conn.commit()

    def record_reconcile_config(
        self,
        run_id: str,
        *,
        config_json: str,
        config_path: str | None = None,
        cycle_id: str | None = None,
    ) -> str:
        """Store the canonical reconcile config content of a run; return its SHA-256.

        config_json is the canonical form (query_builder.reconcile_config_digest), so the
        hash equals ReconcileConfigDigest.sha256 of the same file.
        """
        sha = hashlib.sha256(config_json.encode("utf-8")).hexdigest()
        self._conn.execute(
            """
            INSERT OR REPLACE INTO reconcile_configs (
                run_id, config_path, config_sha256, config_json, cycle_id, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (run_id, config_path, sha, config_json, _clean_cycle_text(cycle_id), _utc_now()),
        )
        self._conn.commit()
        return sha

    def reconcile_run_config(self, run_id: str) -> dict[str, Any] | None:
        """Stored reconcile config of a run: run_id, config_path, config_sha256, config_json,
        cycle_id, recorded_at; None when the run stored no config."""
        row = self._conn.execute(
            "SELECT * FROM reconcile_configs WHERE run_id = ?", (run_id,)
        ).fetchone()
        return dict(row) if row else None

    def reconcile_config_location(self, run_ids: Sequence[str]) -> dict[str, Any]:
        """Where the canonical config content of reconcile runs is stored (#74, #75).

        The content is in the reconcile_configs table of this state database, one row per
        run_id; config_paths are the --config paths the runs were given.
        """
        stored = [self.reconcile_run_config(rid) or {} for rid in run_ids]
        return {
            "state_db": str(self.db_path),
            "table": "reconcile_configs",
            "run_ids": list(run_ids),
            "config_paths": sorted(
                {str(c["config_path"]) for c in stored if c.get("config_path")}
            ),
        }

    def reconcile_config_hash(self, run_id: str) -> str | None:
        """SHA-256 of the canonical reconcile config a run compared with, or None."""
        row = self._conn.execute(
            "SELECT config_sha256 FROM reconcile_configs WHERE run_id = ?", (run_id,)
        ).fetchone()
        return str(row["config_sha256"]) if row else None

    def list_reconciliations(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self._conn.execute(
                "SELECT * FROM reconciliations WHERE run_id = ? ORDER BY model_name, tier",
                (run_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM reconciliations ORDER BY created_at DESC, model_name, tier"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_runs(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM runs ORDER BY started_at DESC, rowid DESC"
        ).fetchall()
        return [dict(r) for r in rows]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def list_source_artifacts(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self._conn.execute(
                "SELECT * FROM source_artifacts WHERE run_id = ? ORDER BY artifact_id",
                (run_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM source_artifacts ORDER BY created_at DESC, artifact_id"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_assessments(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id:
            rows = self._conn.execute(
                "SELECT * FROM assessments WHERE run_id = ? ORDER BY artifact_id",
                (run_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM assessments ORDER BY created_at DESC, artifact_id"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_diagnostics(
        self,
        *,
        run_id: str | None = None,
        severity: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_id:
            clauses.append("run_id = ?")
            params.append(run_id)
        if severity:
            clauses.append("severity = ?")
            params.append(severity.upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self._conn.execute(
            f"SELECT * FROM diagnostics {where} ORDER BY diagnostic_id",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    def _run_seq(self, run_id: str | None) -> int:
        if not run_id:
            return 0
        row = self._conn.execute(
            "SELECT rowid FROM runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        return int(row["rowid"]) if row else 0

    def coverage(self) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """(overall, per folder) coverage of every mapping ingested into this ledger."""
        mapping_ids = [
            str(r["artifact_id"])
            for r in self._conn.execute(
                "SELECT DISTINCT artifact_id FROM source_artifacts WHERE object_type = 'MAPPING'"
            )
        ]
        # Later rows overwrite earlier ones, so each artifact keeps its latest route.
        routes = {
            str(r["artifact_id"]): str(r["route"])
            for r in self._conn.execute("SELECT artifact_id, route FROM assessments ORDER BY rowid")
        }
        conversions = {
            str(c["artifact_id"]): str(c["status"]) for c in self._latest_conversions()
        }
        return summarize_coverage(mapping_ids, conversions=conversions, routes=routes)

    def _latest_conversions(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            """
            WITH ranked AS (
                SELECT c.run_id, c.artifact_id, c.attempt, c.engine_name, c.status,
                       c.emitted_files_json, c.dbt_dir, c.approval_sha256,
                       r.target_dialect, COALESCE(r.rowid, 0) AS run_seq,
                       c.rowid AS conv_seq,
                       ROW_NUMBER() OVER (
                           PARTITION BY c.artifact_id
                           ORDER BY COALESCE(r.rowid, 0) DESC, c.attempt DESC, c.rowid DESC
                       ) AS rn
                FROM conversions c
                LEFT JOIN runs r ON r.run_id = c.run_id
            )
            SELECT run_id, artifact_id, attempt, engine_name, status,
                   emitted_files_json, dbt_dir, approval_sha256, target_dialect,
                   run_seq, conv_seq
            FROM ranked
            WHERE rn = 1
            ORDER BY artifact_id
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def _proposal_artifacts_for_model(self, model_name: str) -> set[str]:
        want = model_name.strip().lower()
        found: set[str] = set()
        rows = self._conn.execute(
            "SELECT proposal_json FROM proposals ORDER BY created_at DESC, rowid DESC"
        ).fetchall()
        for row in rows:
            try:
                data = json.loads(row["proposal_json"] or "{}")
            except json.JSONDecodeError:
                continue
            folder = str(data.get("folder_name") or "").strip().lower()
            for pm in data.get("models") or []:
                if str(pm.get("model_name") or "").strip().lower() == want:
                    sm = str(pm.get("source_mapping") or "").strip().lower()
                    if sm:
                        found.add(sm)
                        if folder:
                            found.add(f"{folder}/{sm}")
        return found

    def _conversions_for_model(self, model_name: str) -> list[dict[str, Any]]:
        want = model_name.strip().lower()
        latest = self._latest_conversions()
        by_file: list[dict[str, Any]] = []
        by_artifact: list[dict[str, Any]] = []
        for conv in latest:
            files = json.loads(conv.get("emitted_files_json") or "[]")
            sql_stems = {
                Path(f).stem.lower() for f in files if Path(f).suffix.lower() == ".sql"
            }
            if want in sql_stems:
                by_file.append(conv)
                continue
            aid = str(conv["artifact_id"]).strip().lower()
            short = aid.rsplit("/", 1)[-1].split("@", 1)[0]
            if aid == want or short == want:
                by_artifact.append(conv)
        if by_file:
            return by_file
        if by_artifact:
            return by_artifact
        prop_aids = self._proposal_artifacts_for_model(model_name)
        if prop_aids:
            return [
                conv
                for conv in latest
                if str(conv["artifact_id"]).strip().lower() in prop_aids
                or str(conv["artifact_id"]).strip().lower().rsplit("/", 1)[-1].split("@", 1)[0]
                in prop_aids
            ]
        return []

    def _revert_verified_conversions_for_model(self, model_name: str) -> None:
        for conv in self._conversions_for_model(model_name):
            if conv["status"] == "VERIFIED":
                self._conn.execute(
                    """
                    UPDATE conversions SET status = 'CONVERTED'
                    WHERE run_id = ? AND artifact_id = ? AND attempt = ?
                      AND status = 'VERIFIED'
                    """,
                    (conv["run_id"], conv["artifact_id"], conv["attempt"]),
                )

    def _promote_verified_conversions(self, signed_models: Sequence[str]) -> None:
        signed_lower = {m.strip().lower() for m in signed_models}
        seen: set[tuple[str, str, int]] = set()
        for model_name in signed_models:
            for conv in self._conversions_for_model(model_name):
                key = (str(conv["run_id"]), str(conv["artifact_id"]), int(conv["attempt"]))
                if key in seen or conv["status"] != "CONVERTED":
                    continue
                seen.add(key)
                files = json.loads(conv.get("emitted_files_json") or "[]")
                targets = _conversion_target_models(files, str(conv["artifact_id"]))
                if all(
                    t.lower() in signed_lower or self._is_model_currently_verified(t)
                    for t in targets
                ):
                    self._conn.execute(
                        """
                        UPDATE conversions SET status = 'VERIFIED'
                        WHERE run_id = ? AND artifact_id = ? AND attempt = ?
                          AND status = 'CONVERTED'
                        """,
                        key,
                    )

    def _reconcile_runs_for_model(self, model_name: str) -> list[tuple[str, dict[str, str]]]:
        """(run_id, {tier: verdict}) of every reconciliation run of a model, newest first."""
        runs = self._conn.execute(
            """
            SELECT run_id, MAX(rowid) AS seq
            FROM reconciliations
            WHERE model_name = ?
            GROUP BY run_id
            ORDER BY seq DESC
            """,
            (model_name,),
        ).fetchall()
        out: list[tuple[str, dict[str, str]]] = []
        for r in runs:
            tiers = self._conn.execute(
                "SELECT tier, verdict FROM reconciliations WHERE run_id = ? AND model_name = ?",
                (r["run_id"], model_name),
            ).fetchall()
            out.append((r["run_id"], {t["tier"]: t["verdict"] for t in tiers}))
        return out

    def _reconcile_run_error_diagnostics(
        self, run_id: str, model_name: str
    ) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            """
            SELECT code, source_artifact, target_path, message
            FROM diagnostics
            WHERE run_id = ? AND severity = 'ERROR'
            ORDER BY diagnostic_id
            """,
            (run_id,),
        ).fetchall()
        if not rows:
            return []
        m_low = model_name.strip().lower()
        other_models = {
            str(r["model_name"]).strip().lower()
            for r in self._conn.execute(
                "SELECT DISTINCT model_name FROM reconciliations"
            ).fetchall()
            if str(r["model_name"]).strip().lower() != m_low
        }
        matched: list[dict[str, Any]] = []
        for row in rows:
            src = str(row["source_artifact"] or "").strip().lower()
            tpath = str(row["target_path"] or "").strip()
            tstem = Path(tpath).stem.lower() if tpath else ""
            if src == m_low or tstem == m_low or src not in other_models:
                matched.append(dict(row))
        return matched

    @staticmethod
    def _run_gate_failures(
        run_id: str,
        tiers: dict[str, str],
        error_diags: Sequence[dict[str, Any]] | None = None,
    ) -> list[str]:
        failures: list[str] = []
        for tier in SIGNOFF_REQUIRED_TIERS:
            verdict = tiers.get(tier)
            if verdict is None:
                failures.append(f"reconciliation run {run_id} did not run tier '{tier}'")
            elif verdict not in SIGNOFF_PASSING_VERDICTS:
                failures.append(f"reconciliation run {run_id} tier '{tier}' is {verdict}")
        if error_diags:
            codes = list(dict.fromkeys(str(d["code"]) for d in error_diags))
            failures.append(
                f"reconciliation run {run_id} recorded ERROR diagnostic(s): {', '.join(codes[:5])}"
            )
        return failures

    def _reconcile_run_cycle_keys(
        self, model_name: str
    ) -> dict[str, tuple[str | None, str | None, str | None]]:
        """run_id -> (cycle_id, cycle_window, data_fingerprint) of every run of a model."""
        rows = self._conn.execute(
            """
            SELECT run_id, MAX(cycle_id) AS cycle_id, MAX(cycle_window) AS cycle_window,
                   MAX(data_fingerprint) AS data_fingerprint
            FROM reconciliations WHERE model_name = ? GROUP BY run_id
            """,
            (model_name,),
        ).fetchall()
        return {
            r["run_id"]: (r["cycle_id"], r["cycle_window"], r["data_fingerprint"]) for r in rows
        }

    def _passing_cycle_streak(
        self, model_name: str, *, binding: _ModelBinding | None = None
    ) -> tuple[list[str], list[str]]:
        """Distinct dual-run cycles in the newest unbroken run of passing reconcile runs.

        Returns (run_ids, failures). run_ids holds, newest first, the newest run of each
        distinct cycle. A cycle is a business date or batch id (cycle_id) or a partition
        window (cycle_window). A passing run repeats an earlier cycle when it shares its
        cycle_id, its window, or its data fingerprint (unchanged data); a passing run with
        neither cycle_id nor window counts as no cycle. Any failing run ends the streak and
        its gate failures are returned.

        With a binding (the conversion a sign-off is bound to), runs older than that
        conversion checked other code and never count, and a run that did not run with
        --dbt-dir on the binding's dbt dir and files fails like a failing tier (#75).
        """
        keys = self._reconcile_run_cycle_keys(model_name)
        seen: dict[str, set[str]] = {"id": set(), "window": set(), "data": set()}
        cycle_runs: list[str] = []
        for run_id, tiers in self._reconcile_runs_for_model(model_name):
            if binding is not None and self._run_seq(run_id) <= binding.conv_seq:
                continue
            errs = self._reconcile_run_error_diagnostics(run_id, model_name)
            failures = (
                self._reconcile_evidence_failures(run_id, binding) if binding is not None else []
            )
            failures += self._run_gate_failures(run_id, tiers, errs)
            if failures:
                return cycle_runs, failures
            cycle_id, window, fingerprint = keys.get(run_id, (None, None, None))
            if cycle_id is None and window is None:
                continue
            marks = {
                "id": cycle_id.lower() if cycle_id else None,
                "window": window,
                "data": fingerprint,
            }
            repeat = any(v is not None and v in seen[k] for k, v in marks.items())
            for k, v in marks.items():
                if v is not None:
                    seen[k].add(v)
            if not repeat:
                cycle_runs.append(run_id)
        return cycle_runs, []

    def consecutive_passing_cycles(self, model_name: str) -> int:
        """Count distinct dual-run cycles in the newest unbroken run of fully passing runs.

        A run passes when all 4 tiers PASS with zero ERRORs; see _passing_cycle_streak for
        what makes a cycle distinct.
        """
        cycle_runs, _failures = self._passing_cycle_streak(model_name)
        return len(cycle_runs)

    def _configured_required_cycles(self, model_name: str) -> int | None:
        row = self._conn.execute(
            """
            SELECT dual_run_cycles_required FROM reconciliations
            WHERE model_name = ?
            ORDER BY rowid DESC LIMIT 1
            """,
            (model_name,),
        ).fetchone()
        if row is None or row["dual_run_cycles_required"] is None:
            return None
        return int(row["dual_run_cycles_required"])

    def _resolve_required_cycles(
        self,
        model_name: str,
        *,
        required_cycles: int | None = None,
        config_required_cycles: int | None = None,
        reconcile_config: ReconcileConfig | None = None,
    ) -> int:
        """Effective dual-run cycle requirement; a caller can raise it, never lower it.

        The base is dual_run_cycles_required from the reconcile config of the model's latest
        reconcile run (the reviewed config, bound by its hash), else DEFAULT_REQUIRED_CYCLES.
        required_cycles (signoff --required-cycles), config_required_cycles (signoff
        --config) and reconcile_config only raise it (#74).
        """
        if required_cycles is not None and required_cycles < 1:
            raise ValueError("required_cycles must be at least 1.")
        if config_required_cycles is not None and config_required_cycles < 1:
            raise ValueError("dual_run_cycles_required must be at least 1.")
        if reconcile_config is not None and reconcile_config.dual_run_cycles_required < 1:
            raise ValueError("dual_run_cycles_required must be at least 1.")

        stored_cfg = self._configured_required_cycles(model_name)
        candidates = [stored_cfg if stored_cfg is not None else DEFAULT_REQUIRED_CYCLES]
        if reconcile_config is not None:
            candidates.append(reconcile_config.dual_run_cycles_required)
        for raised in (config_required_cycles, required_cycles):
            if raised is not None:
                candidates.append(raised)
        return max(candidates)

    def trust_anchor(self) -> TrustAnchor:
        """The operator trust anchor (allowed signers); raises SignatureError when unusable."""
        if self._trust is None:
            try:
                self._trust = load_trust_anchor()
            except SignatureError as exc:
                self._trust = exc
        if isinstance(self._trust, SignatureError):
            raise self._trust
        return self._trust

    def decision_chain_problems(self) -> list[str]:
        """Why the decision hash chain cannot be trusted (empty when it is intact)."""
        rows = self._conn.execute("SELECT * FROM decisions ORDER BY seq").fetchall()
        prev = GENESIS_HASH
        for expected_seq, r in enumerate(rows, start=1):
            row = dict(r)
            seq = int(row["seq"])
            where = f"ledger decision chain is broken at row {seq}"
            if seq != expected_seq:
                return [f"ledger decision chain is broken: row {expected_seq} is missing"]
            if row["prev_hash"] != prev:
                return [f"{where}: it does not follow row {seq - 1} (row removed or inserted)"]
            if text_sha256(str(row["payload"])) != row["payload_sha256"]:
                return [f"{where}: the payload was edited"]
            if _decision_row_hash(row) != row["row_hash"]:
                return [f"{where}: the row was edited"]
            prev = str(row["row_hash"])
        return []

    def ledger_problems(self) -> list[str]:
        """Chain problems plus unsigned legacy sign-off rows that the ledger ignores."""
        problems = self.decision_chain_problems()
        legacy = self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'signoffs'"
        ).fetchone()
        if legacy is not None:
            count = int(self._conn.execute("SELECT COUNT(*) FROM signoffs").fetchone()[0])
            if count:
                problems.append(
                    f"{count} unsigned row(s) in the legacy 'signoffs' table are ignored; "
                    "sign-offs count only when a person signed them"
                )
        return problems

    def append_decision(
        self,
        *,
        kind: str,
        subject: str,
        payload: str,
        signature: str,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Verify ``signature`` over ``payload`` and append it to the decision chain."""
        namespace = DECISION_KINDS.get(kind)
        if namespace is None:
            raise ValueError(f"Unknown decision kind {kind!r}.")
        principal = verify_signature(
            payload, signature, namespace=namespace, anchor=self.trust_anchor()
        )
        problems = self.decision_chain_problems()
        if problems:
            raise LedgerIntegrityError(problems[0])
        last = self._conn.execute(
            "SELECT seq, row_hash FROM decisions ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        row: dict[str, Any] = {
            "seq": int(last["seq"]) + 1 if last else 1,
            "kind": kind,
            "subject": subject,
            "payload": payload,
            "payload_sha256": text_sha256(payload),
            "signature": signature.strip(),
            "principal": principal,
            "run_id": run_id,
            "recorded_at": _utc_now(),
            "prev_hash": str(last["row_hash"]) if last else GENESIS_HASH,
        }
        row["row_hash"] = _decision_row_hash(row)
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO decisions (
                    seq, kind, subject, payload, payload_sha256, signature, principal,
                    run_id, recorded_at, prev_hash, row_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tuple(
                    row[k]
                    for k in (
                        "seq",
                        "kind",
                        "subject",
                        "payload",
                        "payload_sha256",
                        "signature",
                        "principal",
                        "run_id",
                        "recorded_at",
                        "prev_hash",
                        "row_hash",
                    )
                ),
            )
        self._decision_cache[str(row["row_hash"])] = (principal, None)
        return row

    def record_approval_decision(
        self,
        *,
        proposal_id: str,
        payload: str,
        signature: str,
        run_id: str | None = None,
    ) -> str:
        """Record a signed approval once; return its payload SHA-256 for conversion rows."""
        sha = text_sha256(payload)
        existing = self._conn.execute(
            """
            SELECT * FROM decisions
            WHERE kind = 'approval' AND payload_sha256 = ? AND signature = ?
            ORDER BY seq LIMIT 1
            """,
            (sha, signature.strip()),
        ).fetchone()
        if existing is not None:
            problems = self.decision_chain_problems()
            if problems:
                raise LedgerIntegrityError(problems[0])
            _principal, err = self._verify_decision(dict(existing))
            if err is None:
                return sha
        self.append_decision(
            kind="approval",
            subject=proposal_id,
            payload=payload,
            signature=signature,
            run_id=run_id,
        )
        return sha

    def _verify_decision(self, row: dict[str, Any]) -> tuple[str | None, str | None]:
        """(principal, None) when the row's signature verifies now, else (None, reason)."""
        key = str(row["row_hash"])
        cached = self._decision_cache.get(key)
        if cached is not None:
            return cached
        result: tuple[str | None, str | None]
        try:
            payload = json.loads(str(row["payload"]))
            if not isinstance(payload, dict) or payload.get("kind") != row["kind"]:
                raise SignatureError("the payload kind does not match the row")
            if payload.get("tool") != TOOL_NAME:
                raise SignatureError(f"the payload was made for {payload.get('tool')!r}")
            principal = verify_signature(
                str(row["payload"]),
                str(row["signature"]),
                namespace=DECISION_KINDS[str(row["kind"])],
                anchor=self.trust_anchor(),
            )
            if principal != row["principal"]:
                raise SignatureError(
                    f"the row names '{row['principal']}' but the key belongs to '{principal}'"
                )
            result = (principal, None)
        except (SignatureError, json.JSONDecodeError, KeyError) as exc:
            result = (None, f"{row['kind']} decision {row['seq']} is not trusted: {exc}")
        self._decision_cache[key] = result
        return result

    def verified_approval(self, payload_sha256: str) -> tuple[dict[str, Any] | None, str | None]:
        """(approval payload with principal, None) when a signed approval verifies."""
        problems = self.decision_chain_problems()
        if problems:
            return None, problems[0]
        rows = self._conn.execute(
            "SELECT * FROM decisions WHERE kind = 'approval' AND payload_sha256 = ? "
            "ORDER BY seq",
            (payload_sha256,),
        ).fetchall()
        if not rows:
            return None, f"no signed approval {payload_sha256[:12]} is recorded in the ledger"
        reasons: list[str] = []
        for r in rows:
            row = dict(r)
            principal, err = self._verify_decision(row)
            if principal is not None:
                payload = json.loads(str(row["payload"]))
                return {"payload": payload, "principal": principal, "seq": row["seq"]}, None
            reasons.append(err or "signature does not verify")
        return None, reasons[0]

    def record_run_evidence(
        self,
        run_id: str,
        *,
        command: str,
        dbt_dir: str | Path,
        files: dict[str, str | None],
    ) -> None:
        """Store which dbt dir and file hashes a validate or reconcile run checked (#75).

        The reconcile config a run compared with is stored by record_reconcile_config.
        """
        self._conn.execute(
            """
            INSERT OR REPLACE INTO run_evidence (
                run_id, command, dbt_dir, files_json, recorded_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                run_id,
                command,
                str(Path(dbt_dir).expanduser().resolve()),
                json.dumps(files, sort_keys=True),
                _utc_now(),
            ),
        )
        self._conn.commit()

    def run_evidence(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM run_evidence WHERE run_id = ?", (run_id,)
        ).fetchone()
        if row is None:
            return None
        out = dict(row)
        try:
            out["files"] = json.loads(out.pop("files_json") or "{}")
        except json.JSONDecodeError:
            out["files"] = {}
        return out

    def generated_files_for_dbt_dir(self, dbt_dir: str | Path) -> list[str]:
        """Relative paths the latest conversions wrote into ``dbt_dir``."""
        want = str(Path(dbt_dir).expanduser().resolve())
        found: set[str] = set()
        for conv in self._latest_conversions():
            if conv.get("dbt_dir") == want:
                found.update(
                    _relative_to_dir(want, str(f))
                    for f in json.loads(conv.get("emitted_files_json") or "[]")
                )
        return sorted(found)

    def latest_validation_run(self, dbt_dir: str | Path) -> dict[str, Any] | None:
        """Latest validate run that recorded evidence for ``dbt_dir`` (not any dbt dir)."""
        want = str(Path(dbt_dir).expanduser().resolve())
        row = self._conn.execute(
            """
            SELECT r.*, r.rowid AS run_seq
            FROM runs r
            INNER JOIN run_evidence e ON e.run_id = r.run_id
            WHERE r.command = 'validate' AND e.dbt_dir = ?
            ORDER BY r.rowid DESC
            LIMIT 1
            """,
            (want,),
        ).fetchone()
        return dict(row) if row else None

    def _model_binding(
        self, model_name: str, convs: Sequence[dict[str, Any]]
    ) -> tuple[_ModelBinding | None, list[str]]:
        """Bind a model to its conversions' dbt dir, dialect, signed approvals and files."""
        reasons: list[str] = []
        approvals: dict[str, dict[str, str]] = {}
        for c in convs:
            aid, rid = str(c["artifact_id"]), str(c["run_id"])
            if not c.get("dbt_dir"):
                reasons.append(
                    f"conversion of '{aid}' (run {rid}) recorded no dbt dir; "
                    "re-run 'inf2dbt convert'"
                )
            sha = str(c.get("approval_sha256") or "")
            if not sha:
                reasons.append(
                    f"conversion of '{aid}' (run {rid}) was not made from a signed approval; "
                    "approve the proposal with 'inf2dbt approve' and re-run 'inf2dbt convert'"
                )
                continue
            info, err = self.verified_approval(sha)
            if info is None:
                reasons.append(f"conversion of '{aid}' (run {rid}): {err}")
                continue
            if aid not in (info["payload"].get("artifacts") or []):
                reasons.append(
                    f"signed approval {sha[:12]} does not cover '{aid}' (run {rid})"
                )
                continue
            approvals[sha] = {"payload_sha256": sha, "principal": str(info["principal"])}
        dirs = sorted({str(c["dbt_dir"]) for c in convs if c.get("dbt_dir")})
        if len(dirs) > 1:
            reasons.append(f"the conversions of '{model_name}' wrote to several dbt dirs: {dirs}")
        dialects = sorted({str(c.get("target_dialect") or "") for c in convs})
        if len(dialects) > 1:
            reasons.append(
                f"the conversions of '{model_name}' used several target dialects: {dialects}"
            )
        if reasons or not dirs:
            return None, reasons
        dbt_dir = dirs[0]
        rels = sorted(
            {
                _relative_to_dir(dbt_dir, str(f))
                for c in convs
                for f in json.loads(c.get("emitted_files_json") or "[]")
            }
        )
        if not rels:
            return None, [f"the conversions of '{model_name}' recorded no emitted files"]
        hashes = hash_relative_files(Path(dbt_dir), rels)
        missing = [rel for rel, sha in hashes.items() if sha is None]
        if missing:
            shown = ", ".join(missing[:5]) + ("..." if len(missing) > 5 else "")
            return None, [f"emitted file(s) missing from {dbt_dir}: {shown}"]
        return (
            _ModelBinding(
                dbt_dir=dbt_dir,
                target_dialect=dialects[0] or None,
                conversion_run_ids=sorted({str(c["run_id"]) for c in convs}),
                conv_seq=max(int(c["run_seq"]) for c in convs),
                approvals=[approvals[k] for k in sorted(approvals)],
                files={rel: str(sha) for rel, sha in hashes.items()},
            ),
            [],
        )

    @staticmethod
    def _evidence_mismatches(
        evidence: dict[str, Any], files: dict[str, str]
    ) -> list[str]:
        seen = evidence.get("files") or {}
        return [rel for rel, sha in sorted(files.items()) if seen.get(rel) != sha]

    def open_error_diagnostics(self, model_name: str | None = None) -> list[dict[str, Any]]:
        """Return currently open ERROR diagnostics (not superseded by a newer run of that stage)."""
        rows = self._conn.execute(
            """
            SELECT d.diagnostic_id, d.run_id, d.code, d.kind, d.severity,
                   d.source_artifact, d.node_name, d.target_path, d.message,
                   r.command AS run_command, r.rowid AS run_seq
            FROM diagnostics d
            LEFT JOIN runs r ON r.run_id = d.run_id
            WHERE d.severity = 'ERROR'
            ORDER BY d.diagnostic_id
            """
        ).fetchall()
        if not rows:
            return []

        latest_cmd_seq = {
            str(r["command"]): int(r["max_seq"])
            for r in self._conn.execute(
                "SELECT command, MAX(rowid) AS max_seq FROM runs GROUP BY command"
            ).fetchall()
        }
        latest_conv_seq: dict[str, int] = {}
        for conv in self._latest_conversions():
            aid_low = str(conv["artifact_id"]).strip().lower()
            latest_conv_seq[aid_low] = int(conv["run_seq"])
            short = aid_low.rsplit("/", 1)[-1].split("@", 1)[0]
            latest_conv_seq[short] = max(latest_conv_seq.get(short, 0), int(conv["run_seq"]))

        latest_recon_seq = {
            str(r["model_name"]).strip().lower(): int(r["max_seq"])
            for r in self._conn.execute(
                """
                SELECT rec.model_name, MAX(COALESCE(ru.rowid, 0)) AS max_seq
                FROM reconciliations rec
                LEFT JOIN runs ru ON ru.run_id = rec.run_id
                GROUP BY rec.model_name
                """
            ).fetchall()
        }

        open_rows: list[dict[str, Any]] = []
        for row in rows:
            cmd = row["run_command"]
            run_seq = row["run_seq"]
            if cmd is None or run_seq is None:
                open_rows.append(dict(row))
                continue
            src_low = str(row["source_artifact"] or "").strip().lower()
            if cmd == "convert":
                cutoff = latest_conv_seq.get(src_low, latest_cmd_seq.get("convert", 0))
                if int(run_seq) >= cutoff:
                    open_rows.append(dict(row))
            elif cmd == "reconcile":
                cutoff = latest_recon_seq.get(src_low, latest_cmd_seq.get("reconcile", 0))
                if int(run_seq) >= cutoff:
                    open_rows.append(dict(row))
            else:
                if int(run_seq) >= latest_cmd_seq.get(str(cmd), 0):
                    open_rows.append(dict(row))

        if model_name is None or not open_rows:
            return open_rows

        m_low = model_name.strip().lower()
        own_convs = self._conversions_for_model(model_name)
        own_artifacts: set[str] = set()
        for conv in own_convs:
            aid_low = str(conv["artifact_id"]).strip().lower()
            own_artifacts.add(aid_low)
            own_artifacts.add(aid_low.rsplit("/", 1)[-1].split("@", 1)[0])

        own_source_files: set[str] = set()
        other_source_files: set[str] = set()
        other_artifacts: set[str] = set()
        if own_artifacts:
            for conv in self._latest_conversions():
                aid_low = str(conv["artifact_id"]).strip().lower()
                short = aid_low.rsplit("/", 1)[-1].split("@", 1)[0]
                if aid_low not in own_artifacts and short not in own_artifacts:
                    other_artifacts.add(aid_low)
                    other_artifacts.add(short)
            for sa in self._conn.execute(
                "SELECT artifact_id, source_path FROM source_artifacts"
            ).fetchall():
                aid_low = str(sa["artifact_id"]).strip().lower()
                short = aid_low.rsplit("/", 1)[-1].split("@", 1)[0]
                sfile = str(sa["source_path"]).strip().lower()
                if aid_low in own_artifacts or short in own_artifacts:
                    own_source_files.add(sfile)
                else:
                    other_artifacts.add(aid_low)
                    other_artifacts.add(short)
                    other_source_files.add(sfile)
            other_source_files -= own_source_files

        other_reconcile_models = {k for k in latest_recon_seq if k != m_low}

        filtered: list[dict[str, Any]] = []
        for d in open_rows:
            src_low = str(d["source_artifact"] or "").strip().lower()
            tpath = str(d["target_path"] or "").strip()
            tstem = Path(tpath).stem.lower() if tpath else ""
            cmd = d.get("run_command")

            if (
                src_low == m_low
                or tstem == m_low
                or src_low in own_artifacts
                or src_low in own_source_files
            ):
                filtered.append(d)
                continue
            if cmd == "validate":
                filtered.append(d)
                continue
            if cmd == "reconcile":
                if src_low in other_reconcile_models:
                    continue
                filtered.append(d)
                continue
            if cmd in ("convert", "ingest", "assess"):
                if own_artifacts and (
                    src_low in other_artifacts
                    or src_low in other_source_files
                    or src_low in other_reconcile_models
                ):
                    continue
                filtered.append(d)
                continue
            if src_low in other_reconcile_models:
                continue
            filtered.append(d)
        return filtered

    def _reconcile_evidence_failures(self, run_id: str, binding: _ModelBinding) -> list[str]:
        evidence = self.run_evidence(run_id)
        if evidence is None:
            return [
                f"reconciliation run {run_id} recorded no dbt dir evidence "
                f"(run 'inf2dbt reconcile --dbt-dir {binding.dbt_dir}')"
            ]
        if evidence["dbt_dir"] != binding.dbt_dir:
            return [
                f"reconciliation run {run_id} ran on {evidence['dbt_dir']}, "
                f"not on {binding.dbt_dir}"
            ]
        changed = self._evidence_mismatches(evidence, binding.files)
        if changed:
            return [f"file(s) changed after reconciliation run {run_id}: {_shown(changed)}"]
        return []

    def _validation_reasons(
        self, binding: _ModelBinding, conversion_run_id: str | None
    ) -> tuple[str | None, list[str]]:
        val = self.latest_validation_run(binding.dbt_dir)
        if val is None:
            return None, [
                f"no validate run on {binding.dbt_dir} is recorded "
                f"(run 'inf2dbt validate --dbt-dir {binding.dbt_dir} --dbt-compile')"
            ]
        val_id = str(val["run_id"])
        if int(val["run_seq"]) <= binding.conv_seq:
            return None, [
                f"the latest validate run {val_id} on {binding.dbt_dir} is older than "
                f"conversion run {conversion_run_id} (run 'inf2dbt validate --dbt-compile')"
            ]
        reasons: list[str] = []
        if val["status"] != "COMPLETED":
            reasons.append(f"latest validation run {val_id} has status {val['status']}")
        gates = self.validation_gate_verdicts(val_id)
        overall = gates.get("overall")
        if overall is not None and overall != "PASS":
            reasons.append(f"latest validation run {val_id} is {overall}")
        else:
            bad_gates = [
                f"{g}={v}" for g, v in sorted(gates.items()) if v not in ("PASS", "SKIPPED")
            ]
            if bad_gates:
                reasons.append(
                    f"latest validation run {val_id} has non-passing gate(s): "
                    + ", ".join(bad_gates)
                )
        compile_verdict = gates.get("dbt_compile")
        if compile_verdict != "PASS":
            reasons.append(
                f"latest validation run {val_id} did not pass dbt_compile "
                f"(status: {compile_verdict or 'NOT_RUN'}; "
                "run 'inf2dbt validate --dbt-compile')"
            )
        evidence = self.run_evidence(val_id) or {}
        changed = self._evidence_mismatches(evidence, binding.files)
        if changed:
            reasons.append(f"file(s) changed after validate run {val_id}: {_shown(changed)}")
        return (None if reasons else val_id), reasons

    def check_sign_off(
        self,
        model_name: str,
        *,
        required_cycles: int | None = None,
        config_required_cycles: int | None = None,
        reconcile_config: ReconcileConfig | None = None,
    ) -> SignOffCheck:
        """Check the sign-off gates for one model without recording anything.

        Gates: the decision chain is intact; every latest conversion of the model is
        CONVERTED, wrote to one dbt dir with one dialect, and was made from a signed approval
        that still verifies (#72, #73); every emitted file exists; the latest validate run on
        that dbt dir is newer than the conversion, passed every gate including dbt_compile,
        and saw the same file hashes; zero open ERROR diagnostics; and the newest unbroken
        run of reconciliation runs newer than the conversion covers required_cycles distinct
        dual-run cycles (see _passing_cycle_streak), each with all four tiers (schema, count,
        row, data) at PASS, run with --dbt-dir on that dbt dir, seeing the same file hashes,
        and all with one canonical reconcile config hash (reconcile_config_hash) (#74, #75).
        """
        eff_cycles = self._resolve_required_cycles(
            model_name,
            required_cycles=required_cycles,
            config_required_cycles=config_required_cycles,
            reconcile_config=reconcile_config,
        )
        reasons: list[str] = list(self.decision_chain_problems())
        conversion_run_id: str | None = None
        binding: _ModelBinding | None = None

        convs = self._conversions_for_model(model_name)
        if not convs:
            reasons.append(
                f"no CONVERTED conversion recorded for model '{model_name}' "
                "(run 'inf2dbt convert' first)"
            )
        else:
            bad_conv = [c for c in convs if c["status"] not in ("CONVERTED", "VERIFIED")]
            for c in bad_conv:
                reasons.append(
                    f"latest conversion for '{c['artifact_id']}' has status {c['status']} "
                    "(must be CONVERTED before sign-off)"
                )
            if not bad_conv:
                conversion_run_id = str(max(convs, key=lambda c: int(c["run_seq"]))["run_id"])
                binding, binding_reasons = self._model_binding(model_name, convs)
                reasons.extend(binding_reasons)
                if binding is None and not binding_reasons:
                    reasons.append(f"the conversion of '{model_name}' is not bound to its code")

        validation_run_id: str | None = None
        if binding is not None:
            validation_run_id, val_reasons = self._validation_reasons(binding, conversion_run_id)
            reasons.extend(val_reasons)

        open_errs = self.open_error_diagnostics(model_name)
        if open_errs:
            codes = list(dict.fromkeys(str(d["code"]) for d in open_errs))
            shown = ", ".join(codes[:5]) + ("..." if len(codes) > 5 else "")
            reasons.append(f"{len(open_errs)} open ERROR diagnostic(s) block sign-off: {shown}")

        runs = self._reconcile_runs_for_model(model_name)
        run_ids: list[str] = []
        config_hashes: set[str | None] = set()
        streak_failures: list[str] = []
        if binding is None:
            passing_cycles = self.consecutive_passing_cycles(model_name)
        else:
            cycle_runs, streak_failures = self._passing_cycle_streak(model_name, binding=binding)
            passing_cycles = len(cycle_runs)
            run_ids = cycle_runs[:eff_cycles]
            config_hashes = {self.reconcile_config_hash(rid) for rid in run_ids}
        if not runs:
            reasons.append("no reconciliation run is recorded for this model")
        elif binding is not None:
            if len(run_ids) < eff_cycles:
                if not run_ids and streak_failures:
                    reasons.extend(streak_failures)
                else:
                    msg = (
                        f"{len(run_ids)} passing reconciliation run(s) newer than conversion "
                        f"run {conversion_run_id} recorded for distinct dual-run cycles, "
                        f"{eff_cycles} consecutive passing run(s) required (dual-run window; "
                        "each cycle needs its own --cycle-id or partition window and changed "
                        "data)"
                    )
                    if streak_failures:
                        msg += f" ({'; '.join(streak_failures)})"
                    reasons.append(msg)
            elif len(config_hashes) != 1 or None in config_hashes:
                reasons.append(
                    "the reconciliation runs in the dual-run window did not all record the "
                    "same reconcile config hash"
                )
        config_sha256 = next(iter(config_hashes)) if len(config_hashes) == 1 else None

        return SignOffCheck(
            model_name=model_name,
            eligible=not reasons,
            reasons=reasons,
            reconcile_run_ids=run_ids if not reasons else [],
            validation_run_id=validation_run_id,
            conversion_run_id=conversion_run_id,
            required_cycles=eff_cycles,
            passing_cycles=passing_cycles,
            dbt_dir=binding.dbt_dir if binding else None,
            target_dialect=binding.target_dialect if binding else None,
            conversion_run_ids=binding.conversion_run_ids if binding else [],
            approvals=binding.approvals if binding else [],
            files=binding.files if binding else {},
            reconcile_config_sha256=config_sha256,
            reconcile_config_stored_in=(
                self.reconcile_config_location(run_ids) if config_sha256 else None
            ),
        )

    @staticmethod
    def _signoff_names(models: str | Sequence[str]) -> list[str]:
        names = [models] if isinstance(models, str) else list(models)
        names = list(dict.fromkeys(n.strip() for n in names if n and n.strip()))
        if not names:
            raise ValueError("sign_off needs at least one model name.")
        return names

    def prepare_sign_off(
        self,
        models: str | Sequence[str],
        *,
        wave: str | None = None,
        note: str | None = None,
        required_cycles: int | None = None,
        required_cycles_by_model: dict[str, int] | None = None,
        reconcile_config: ReconcileConfig | None = None,
    ) -> SignOffRequest:
        """Check every model and build the sign-off request a person signs (#75).

        Raises SignOffRefusedError when any model fails a gate of check_sign_off.
        """
        names = self._signoff_names(models)
        cycles_map = required_cycles_by_model or {}
        checks = [
            self.check_sign_off(
                n,
                required_cycles=required_cycles,
                config_required_cycles=cycles_map.get(n),
                reconcile_config=reconcile_config,
            )
            for n in names
        ]
        if not all(c.eligible for c in checks):
            raise SignOffRefusedError(checks)
        doc = {
            "kind": "signoff",
            "tool": TOOL_NAME,
            "version": 1,
            "decision": "VERIFIED",
            "wave": wave,
            "note": note,
            "models": [c.manifest() for c in checks],
        }
        text = canonical_payload(doc)
        return SignOffRequest(text=text, sha256=text_sha256(text), checks=checks)

    def sign_off(
        self,
        models: str | Sequence[str],
        *,
        signature: str,
        wave: str | None = None,
        note: str | None = None,
        required_cycles: int | None = None,
        required_cycles_by_model: dict[str, int] | None = None,
        reconcile_config: ReconcileConfig | None = None,
        run_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Record a person-signed VERIFIED sign-off for each model, all or nothing.

        ``signature`` is an SSH signature (namespace ``2dbt-signoff``) over the text of
        ``prepare_sign_off`` for the same arguments. Raises SignOffRefusedError (nothing
        recorded) when a gate fails or the signer approved one of the models (separation of
        duties), SignatureError when the signature does not verify against the allowed
        signers, and ValueError when no model is given.
        """
        request = self.prepare_sign_off(
            models,
            wave=wave,
            note=note,
            required_cycles=required_cycles,
            required_cycles_by_model=required_cycles_by_model,
            reconcile_config=reconcile_config,
        )
        anchor = self.trust_anchor()
        principal = verify_signature(
            request.text, signature, namespace=SIGNOFF_NAMESPACE, anchor=anchor
        )
        if not anchor.allow_same_signer:
            checks = [
                replace(
                    c,
                    eligible=False,
                    reasons=[
                        f"'{principal}' approved this model and may not also sign it off "
                        "(separation of duties)"
                    ],
                )
                if principal in {a["principal"] for a in c.approvals}
                else c
                for c in request.checks
            ]
            if not all(c.eligible for c in checks):
                raise SignOffRefusedError(checks)
        row = self.append_decision(
            kind="signoff",
            subject=wave or "-",
            payload=request.text,
            signature=signature,
            run_id=run_id,
        )
        with self._conn:
            self._promote_verified_conversions([c.model_name for c in request.checks])
        payload = json.loads(request.text)
        return [_signoff_row(row, payload, entry) for entry in payload["models"]]

    def _signoff_decisions(self) -> list[dict[str, Any]]:
        """Every sign-off decision, newest first, with its payload and trust verdict."""
        chain = self.decision_chain_problems()
        out: list[dict[str, Any]] = []
        for r in self._conn.execute(
            "SELECT * FROM decisions WHERE kind = 'signoff' ORDER BY seq DESC"
        ).fetchall():
            row = dict(r)
            try:
                payload = json.loads(str(row["payload"]))
            except json.JSONDecodeError:
                payload = {}
            error = chain[0] if chain else self._verify_decision(row)[1]
            out.append(
                {
                    "row": row,
                    "payload": payload if isinstance(payload, dict) else {},
                    "error": error,
                }
            )
        return out

    def list_signoffs(
        self,
        *,
        model_name: str | None = None,
        wave: str | None = None,
        include_untrusted: bool = False,
    ) -> list[dict[str, Any]]:
        """Sign-off rows per model, newest first, from verified signed decisions.

        With include_untrusted, rows of decisions whose chain or signature fails are kept and
        carry ``trust_error``, so status can show them as INVALIDATED instead of hiding them.
        """
        out: list[dict[str, Any]] = []
        for dec in self._signoff_decisions():
            if dec["error"] and not include_untrusted:
                continue
            payload = dec["payload"]
            if wave and payload.get("wave") != wave:
                continue
            for entry in payload.get("models") or []:
                if not isinstance(entry, dict):
                    continue
                if model_name and entry.get("model") != model_name:
                    continue
                out.append(_signoff_row(dec["row"], payload, entry, error=dec["error"]))
        return out

    def _signoff_invalidation_reasons(
        self, model_name: str, latest: dict[str, Any]
    ) -> list[str]:
        later_failures: list[str] = []
        if latest.get("trust_error"):
            later_failures.append(str(latest["trust_error"]))
        manifest = latest.get("manifest") or {}
        dbt_dir = manifest.get("dbt_dir")
        files = {
            str(f.get("path")): str(f.get("sha256"))
            for f in manifest.get("files") or []
            if isinstance(f, dict)
        }
        if not dbt_dir or not files:
            later_failures.append("the signed manifest names no dbt dir or files")
        else:
            current = hash_relative_files(Path(dbt_dir), list(files))
            changed = [rel for rel, sha in sorted(files.items()) if current.get(rel) != sha]
            if changed:
                later_failures.append(f"file(s) changed after sign-off: {_shown(changed)}")

        signed_runs = set(latest["reconcile_run_ids"])
        signed_config = manifest.get("reconcile_config_sha256")
        changed_configs = [
            rid
            for rid in sorted(signed_runs)
            if signed_config and self.reconcile_config_hash(rid) != signed_config
        ]
        if changed_configs:
            later_failures.append(
                "stored reconcile config changed after sign-off for run(s): "
                + _shown(changed_configs)
            )
        for run_id, tiers in self._reconcile_runs_for_model(model_name):
            if run_id in signed_runs:
                break
            errs = self._reconcile_run_error_diagnostics(run_id, model_name)
            later_failures.extend(self._run_gate_failures(run_id, tiers, errs))

        signed_convs = set(manifest.get("conversion_run_ids") or [])
        for conv in self._conversions_for_model(model_name):
            if str(conv["run_id"]) not in signed_convs:
                later_failures.append(
                    f"newer conversion run {conv['run_id']} superseded sign-off"
                )

        signed_val_run = latest.get("validation_run_id")
        if dbt_dir and signed_val_run:
            val = self.latest_validation_run(dbt_dir)
            if val is not None and int(val["run_seq"]) > self._run_seq(signed_val_run):
                overall = self.validation_gate_verdicts(str(val["run_id"])).get("overall")
                if val["status"] != "COMPLETED" or overall not in (None, "PASS"):
                    later_failures.append(
                        f"later validation run {val['run_id']} on {dbt_dir} is "
                        f"{overall or val['status']}"
                    )

        open_errs = self.open_error_diagnostics(model_name)
        if open_errs:
            codes = list(dict.fromkeys(str(d["code"]) for d in open_errs))
            later_failures.append(
                f"{len(open_errs)} open ERROR diagnostic(s): {', '.join(codes[:5])}"
            )
        return later_failures

    def _is_model_currently_verified(self, model_name: str) -> bool:
        signoffs = self.list_signoffs(model_name=model_name, include_untrusted=True)
        if not signoffs:
            return False
        return not self._signoff_invalidation_reasons(model_name, signoffs[0])

    def list_signoff_status(
        self,
        models: Sequence[str] | None = None,
        *,
        wave: str | None = None,
        required_cycles: int | None = None,
        reconcile_config: ReconcileConfig | None = None,
    ) -> list[dict[str, Any]]:
        """Sign-off status per model: VERIFIED, INVALIDATED or NOT_VERIFIED.

        VERIFIED: a person-signed sign-off whose signature and chain still verify, every file
        in its manifest is unchanged, and every reconciliation run recorded after the sign-off
        still passes all four tiers with no newer conversion, failed validation, or open ERROR
        diagnostic. INVALIDATED: signed off, but one of those no longer holds (the reason
        says which); VERIFIED conversions of the model return to CONVERTED. NOT_VERIFIED:
        never signed off; reason says which gate blocks it (or that it is eligible).
        """
        all_signoffs = self.list_signoffs(include_untrusted=True)
        if models is None:
            if wave:
                names = sorted({r["model_name"] for r in all_signoffs if r["wave"] == wave})
            else:
                rows = self._conn.execute(
                    "SELECT DISTINCT model_name FROM reconciliations"
                ).fetchall()
                names = sorted(
                    {str(r["model_name"]) for r in rows}
                    | {str(r["model_name"]) for r in all_signoffs}
                )
        else:
            names = list(models)

        out: list[dict[str, Any]] = []
        reverted = False
        for name in names:
            signoffs = [
                r
                for r in all_signoffs
                if r["model_name"] == name and (not wave or r["wave"] == wave)
            ]
            if not signoffs:
                check = self.check_sign_off(
                    name,
                    required_cycles=required_cycles,
                    reconcile_config=reconcile_config,
                )
                out.append(
                    {
                        "model_name": name,
                        "status": "NOT_VERIFIED",
                        "wave": None,
                        "signed_off_by": None,
                        "signed_off_at": None,
                        "reconcile_run_ids": [],
                        "reason": (
                            "eligible for sign-off" if check.eligible else "; ".join(check.reasons)
                        ),
                    }
                )
                continue
            latest = signoffs[0]
            later_failures = self._signoff_invalidation_reasons(name, latest)
            status: SignOffStatus = "INVALIDATED" if later_failures else "VERIFIED"
            if later_failures:
                self._revert_verified_conversions_for_model(name)
                reverted = True
            out.append(
                {
                    "model_name": name,
                    "status": status,
                    "wave": latest["wave"],
                    "signed_off_by": latest["signed_off_by"],
                    "signed_off_at": latest["signed_off_at"],
                    "reconcile_run_ids": latest["reconcile_run_ids"],
                    "reason": "; ".join(later_failures) if later_failures else "signed off",
                }
            )
        if reverted:
            self._conn.commit()
        return out


def _shown(items: Sequence[str], limit: int = 5) -> str:
    return ", ".join(items[:limit]) + ("..." if len(items) > limit else "")


def _signoff_row(
    row: dict[str, Any],
    payload: dict[str, Any],
    entry: dict[str, Any],
    *,
    error: str | None = None,
) -> dict[str, Any]:
    conv_ids = [str(c) for c in entry.get("conversion_run_ids") or []]
    return {
        "signoff_id": f"decision_{row['seq']}",
        "model_name": str(entry.get("model") or ""),
        "wave": payload.get("wave"),
        "signed_off_by": row["principal"],
        "signed_off_at": row["recorded_at"],
        "reconcile_run_ids": [str(r) for r in entry.get("reconcile_run_ids") or []],
        "validation_run_id": entry.get("validation_run_id"),
        "conversion_run_id": conv_ids[-1] if conv_ids else None,
        "conversion_run_ids": conv_ids,
        "note": payload.get("note"),
        "manifest": entry,
        "trust_error": error,
    }
