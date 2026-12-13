"""Informatica PowerCenter .par / .prm parameter file parser and scoped resolver."""

from __future__ import annotations

import re
from pathlib import Path

from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import MappingIR

_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*$")
_PARAM_REF_RE = re.compile(
    r"(?:\$\$[A-Za-z_][A-Za-z0-9_]*"
    r"|\$(?:DBConnection[A-Za-z0-9_]*|SourceTableName[A-Za-z0-9_]*"
    r"|TargetTableName[A-Za-z0-9_]*|Param[A-Za-z0-9_]+))",
    re.IGNORECASE,
)


def _normalize_scope(scope: str) -> str:
    return scope.strip().lower()


def _normalize_key(key: str) -> str:
    return key.strip().lower()


class ParameterStore:
    """Scoped lookup table for Informatica .par / .prm parameter files."""

    def __init__(self) -> None:
        self._scopes: dict[str, dict[str, tuple[str, str]]] = {}

    @property
    def scopes(self) -> list[str]:
        return sorted(self._scopes.keys())

    def load_file(self, path: Path) -> None:
        """Parse an Informatica parameter file (.par / .prm) into this store."""
        raw = path.read_bytes()
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = raw.decode("cp1252", errors="replace")
        self.load_text(text)

    def load_paths(self, paths: list[Path]) -> None:
        """Load one or more parameter files or directories containing .par / .prm files."""
        for raw_path in paths:
            path = raw_path.expanduser().resolve()
            if not path.exists():
                raise FileNotFoundError(f"Parameter path does not exist: {raw_path}")
            if path.is_file():
                self.load_file(path)
            elif path.is_dir():
                for child in sorted(path.rglob("*")):
                    if child.is_file() and child.suffix.lower() in (".par", ".prm"):
                        self.load_file(child)

    def load_text(self, text: str) -> None:
        """Parse raw parameter file text into scoped key/value bindings."""
        current_scope = "global"
        for raw_line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
            line = raw_line.strip()
            if not line or line.startswith("#") or line.startswith(";"):
                continue
            sec_match = _SECTION_RE.match(line)
            if sec_match:
                current_scope = _normalize_scope(sec_match.group(1))
                self._scopes.setdefault(current_scope, {})
                continue
            if "=" in line:
                key, value = line.split("=", 1)
                key_clean = key.strip()
                if not key_clean:
                    continue
                self._scopes.setdefault(current_scope, {})[_normalize_key(key_clean)] = (
                    key_clean,
                    value.strip(),
                )

    def _candidate_scopes(
        self,
        *,
        folder: str | None = None,
        workflow: str | None = None,
        session: str | None = None,
    ) -> list[str]:
        candidates: list[str] = []
        f = folder.strip().lower() if folder else None
        w = workflow.strip().lower() if workflow else None
        s = session.strip().lower() if session else None

        if f and w and s:
            candidates.append(f"{f}.wf:{w}.st:{s}")
            prefix = f"{f}.wf:{w}.wt:"
            suffix = f".st:{s}"
            for scope_name in sorted(self._scopes.keys()):
                if scope_name.startswith(prefix) and scope_name.endswith(suffix):
                    candidates.append(scope_name)
        if w and s:
            candidates.append(f"wf:{w}.st:{s}")
        if f and s:
            candidates.append(f"{f}.st:{s}")
        if s:
            candidates.append(f"st:{s}")
            candidates.append(s)
        if f and w:
            candidates.append(f"{f}.wf:{w}")
        if w:
            candidates.append(f"wf:{w}")
            candidates.append(w)
        if f:
            candidates.append(f)
        candidates.append("global")
        return candidates

    def resolve(
        self,
        param_name: str,
        *,
        folder: str | None = None,
        workflow: str | None = None,
        session: str | None = None,
    ) -> str | None:
        """Resolve a parameter using Informatica scope precedence (most specific wins)."""
        key = _normalize_key(param_name)
        for scope in self._candidate_scopes(folder=folder, workflow=workflow, session=session):
            entries = self._scopes.get(scope)
            if entries and key in entries:
                return entries[key][1]
        return None


def extract_referenced_params(mapping: MappingIR) -> list[str]:
    """Collect all mapping variables and parameter references used in a MappingIR."""
    ordered: list[str] = []
    seen_lower: set[str] = set()

    def _add(token: str) -> None:
        key = token.lower()
        if key not in seen_lower:
            seen_lower.add(key)
            ordered.append(token)

    for var in mapping.variables:
        _add(var.name)

    for node in mapping.nodes:
        for val in node.attributes.values():
            for match in _PARAM_REF_RE.findall(val):
                _add(match)
        for port in node.ports:
            if port.expression:
                for match in _PARAM_REF_RE.findall(port.expression):
                    _add(match)
            if port.default_value:
                for match in _PARAM_REF_RE.findall(port.default_value):
                    _add(match)

    for inst_attrs in mapping.session_overrides.values():
        for val in inst_attrs.values():
            for match in _PARAM_REF_RE.findall(val):
                _add(match)

    return ordered


def resolve_mapping_params(
    mapping: MappingIR,
    store: ParameterStore | None,
    *,
    workflow_name: str | None = None,
    session_name: str | None = None,
    param_defaults: dict[str, str] | None = None,
) -> tuple[dict[str, str], list[ConversionDiagnostic]]:
    """Resolve all parameters referenced by a mapping and emit INF-ING-002 for missing ones."""
    resolved: dict[str, str] = {}
    diagnostics: list[ConversionDiagnostic] = []

    var_defaults = {
        v.name.lower(): v.default_value
        for v in mapping.variables
        if v.default_value is not None and v.default_value != ""
    }
    override_defaults = {k.lower(): v for k, v in (param_defaults or {}).items()}
    effective_session = session_name or mapping.session_name

    for param in extract_referenced_params(mapping):
        val: str | None = None
        if store is not None:
            val = store.resolve(
                param,
                folder=mapping.folder_name,
                workflow=workflow_name,
                session=effective_session,
            )
        if val is None:
            val = override_defaults.get(param.lower())
        if val is None:
            val = var_defaults.get(param.lower())

        if val is not None:
            resolved[param] = val
        else:
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-ING-002",
                    source_artifact=mapping.artifact_id,
                    message=(
                        f"Missing parameter binding for '{param}' "
                        f"(folder={mapping.folder_name}, workflow={workflow_name or '-'}, "
                        f"session={effective_session or '-'})"
                    ),
                )
            )

    return resolved, diagnostics
