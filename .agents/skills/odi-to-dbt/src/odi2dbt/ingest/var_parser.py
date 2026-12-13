"""ODI 12c variable parser and scoped resolver (#PROJECT.VAR, #GLOBAL.VAR, #VAR, :PROJECT.VAR).

Reference detection:
- `#QUAL.VAR` / `#VAR` substitution references, and `:QUAL.VAR` / `:VAR` bind references.
- ODI sequence references (`#P.SEQ_NEXTVAL`, `:P.SEQ_CURRVAL`) are not variables.
- Inside single-quoted SQL literals: `:` binds are never references (for example 'HH24:MI:SS');
  an unqualified `#X` is a reference only when a variable X is declared (SnpVar) or bound in the
  store (so '#N/A' is text). A qualified `#P.V` inside quotes is a reference (ODI substitutes it).

Scope rules for resolution (explicit qualifier wins, no fallback across qualifiers):
- `#GLOBAL.V` -> run sections (package, mapping, project.mapping, folder), then [global] only.
- `#PRJ.V`    -> run sections, then [PRJ] only. Never [global] and never another project.
- `#V`        -> run sections, then the mapping's project section. Never [global].
"""

from __future__ import annotations

import re
from pathlib import Path

from odi2dbt.core.strict_yaml import load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import MappingIR

_IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
_ODI_VAR_RE = re.compile(rf"(?<![A-Za-z0-9_#:$])([#:])(?:({_IDENT})\.)?({_IDENT})(?![A-Za-z0-9_])")
_SEQUENCE_SUFFIX_RE = re.compile(r"_(?:NEXTVAL|CURRVAL)$", re.IGNORECASE)
_SQL_STRING_RE = re.compile(r"'(?:[^']|'')*'")

_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*$")

GLOBAL_SCOPE = "global"


class VariableStore:
    """Scoped store for ODI variable bindings loaded from .yml, .properties, or .par files.

    Text format (.properties/.par/.prm): `[section]` headers, `KEY=VALUE` lines, and comment lines
    starting with `#`, `;` or `!`. A leading `-` on a key (startscen style) is ignored.
    In the default section (and in YAML top-level keys), a qualified key `PRJ.VAR` is stored in the
    `[PRJ]` section and `GLOBAL.VAR` in `[global]`; an unqualified key goes to `[global]`.
    """

    def __init__(self) -> None:
        self._scopes: dict[str, dict[str, str]] = {}

    def load_file(self, path: Path) -> None:
        resolved = path.expanduser().resolve()
        suffix = resolved.suffix.lower()
        if suffix in (".yml", ".yaml"):
            data = load_yaml_strict(resolved) or {}
            if isinstance(data, dict):
                for key, val in data.items():
                    if isinstance(val, dict):
                        scope = str(key).strip().lower()
                        for sub_k, sub_v in val.items():
                            self._put(scope, str(sub_k), str(sub_v))
                    else:
                        self._put_default(str(key), str(val))
        else:
            text = resolved.read_text(encoding="utf-8", errors="strict")
            self.load_text(text)

    def load_paths(self, paths: list[Path]) -> None:
        for raw in paths:
            p = raw.expanduser().resolve()
            if not p.exists():
                raise FileNotFoundError(f"Variable file path does not exist: {raw}")
            if p.is_file():
                self.load_file(p)
            elif p.is_dir():
                for child in sorted(p.rglob("*")):
                    if child.is_file() and child.suffix.lower() in (
                        ".yml",
                        ".yaml",
                        ".properties",
                        ".par",
                        ".prm",
                    ):
                        self.load_file(child)

    def load_text(self, text: str) -> None:
        current_scope: str | None = None
        for raw_line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
            line = raw_line.strip()
            if not line or line.startswith(("#", ";", "!")):
                continue
            sec = _SECTION_RE.match(line)
            if sec:
                current_scope = sec.group(1).strip().lower()
                self._scopes.setdefault(current_scope, {})
                continue
            if "=" in line:
                key, val = line.split("=", 1)
                key = key.strip().lstrip("-")
                if current_scope is None:
                    self._put_default(key, val.strip())
                else:
                    self._put(current_scope, key, val.strip())

    def _put_default(self, key: str, value: str) -> None:
        clean = key.strip().lstrip("#:").lower()
        if "." in clean:
            qual, short = clean.split(".", 1)
            self._put(qual, short, value)
        else:
            self._put(GLOBAL_SCOPE, clean, value)

    def _put(self, scope: str, key: str, value: str) -> None:
        clean_key = key.strip().lstrip("#:").lower()
        if not clean_key:
            return
        self._scopes.setdefault(scope, {})[clean_key] = value

    def knows_short_name(self, short_name: str) -> bool:
        key = short_name.lower()
        return any(
            key in entries or any(k.endswith("." + key) for k in entries)
            for entries in self._scopes.values()
        )

    def resolve(
        self,
        var_ref: str,
        *,
        project: str | None = None,
        folder: str | None = None,
        package: str | None = None,
        mapping: str | None = None,
    ) -> str | None:
        clean = var_ref.strip().lstrip("#:").lower()
        qualifier, short_name = clean.split(".", 1) if "." in clean else (None, clean)
        proj = (project or "").lower() or None

        run_scopes: list[str] = []
        for s in (
            f"{proj}.{mapping.lower()}" if proj and mapping else None,
            package.lower() if package else None,
            mapping.lower() if mapping else None,
            folder.lower() if folder else None,
        ):
            if s and s not in run_scopes:
                run_scopes.append(s)

        effective_qual = qualifier or proj
        for scope in run_scopes:
            entries = self._scopes.get(scope) or {}
            if clean in entries:
                return entries[clean]
            if effective_qual and f"{effective_qual}.{short_name}" in entries:
                return entries[f"{effective_qual}.{short_name}"]
            if short_name in entries:
                return entries[short_name]

        if effective_qual is None:
            return None
        owner = self._scopes.get(effective_qual) or {}
        if short_name in owner:
            return owner[short_name]
        if f"{effective_qual}.{short_name}" in owner:
            return owner[f"{effective_qual}.{short_name}"]
        return None


def _declared_short_names(mapping: MappingIR) -> set[str]:
    return {
        (v.get("name") or "").lstrip("#").split(".")[-1].lower()
        for v in mapping.variables
        if v.get("name")
    }


def scan_var_refs(text: str | None, *, known_short_names: set[str] | None = None) -> list[str]:
    """Return variable reference tokens in one text, in order (with their '#' or ':' sigil)."""
    if not text:
        return []
    known = known_short_names or set()
    quoted_spans = [m.span() for m in _SQL_STRING_RE.finditer(text)]

    def _in_quotes(pos: int) -> bool:
        return any(a <= pos < b for a, b in quoted_spans)

    out: list[str] = []
    for match in _ODI_VAR_RE.finditer(text):
        sigil, qual, name = match.group(1), match.group(2), match.group(3)
        if _SEQUENCE_SUFFIX_RE.search(name):
            continue
        if sigil == ":" and text[match.end() : match.end() + 1] == "=":
            continue
        if _in_quotes(match.start()):
            if sigil == ":":
                continue
            if qual is None and name.lower() not in known:
                continue
        out.append(f"{sigil}{qual}.{name}" if qual else f"{sigil}{name}")
    return out


def _mapping_texts(mapping: MappingIR) -> list[str]:
    texts: list[str] = []
    texts.extend(mapping.deploy_props.values())
    for comp in mapping.components:
        texts.extend(comp.properties.values())
        for pexpr in comp.property_expressions.values():
            texts.append(pexpr.get("text") or "")
            texts.append(pexpr.get("parsed") or "")
        for cp_props in comp.cp_properties.values():
            texts.extend(cp_props.values())
        for attr in comp.attributes:
            texts.append(attr.expression or "")
            texts.append(attr.parsed_expression or "")
            for iexpr in attr.input_expressions.values():
                texts.append(iexpr.get("expression") or "")
                texts.append(iexpr.get("parsed_expression") or "")
        for km in comp.knowledge_modules:
            texts.extend(km.options.values())
        for con in comp.constraints:
            for key in ("expression", "condition", "sql", "expr"):
                val = con.get(key)
                if isinstance(val, str) and val:
                    texts.append(val)
    return texts


def extract_referenced_vars(mapping: MappingIR, *, store: VariableStore | None = None) -> list[str]:
    """Extract #PROJECT.VAR / #GLOBAL.VAR / #VAR / :PROJECT.VAR tokens referenced in a MappingIR.

    Only tokens used in mapping texts are returned; declared but unused SnpVar rows are not.
    """
    known = _declared_short_names(mapping)
    ordered: list[str] = []
    seen: set[str] = set()
    for text in _mapping_texts(mapping):
        known_here = known
        if store is not None:
            known_here = known | {n for n in _unqualified_names(text) if store.knows_short_name(n)}
        for token in scan_var_refs(text, known_short_names=known_here):
            key = token.lower()
            if key not in seen:
                seen.add(key)
                ordered.append(token)
    return ordered


def _unqualified_names(text: str) -> set[str]:
    return {m.group(3).lower() for m in _ODI_VAR_RE.finditer(text) if m.group(2) is None}


def _var_scope_and_short(var_entry: dict[str, str]) -> tuple[str, str]:
    raw_name = (var_entry.get("name") or "").strip().lstrip("#:").lower()
    if not raw_name:
        return "", ""
    if "." in raw_name:
        name_scope, short = raw_name.split(".", 1)
    else:
        name_scope, short = "", raw_name
    scope = (var_entry.get("scope") or "").strip().lower() or name_scope
    return scope, short


def _xml_default_index(mapping: MappingIR) -> dict[str, str]:
    out: dict[str, str] = {}
    for v in mapping.variables:
        scope, short = _var_scope_and_short(v)
        default = v.get("default")
        if not short or default is None or default == "":
            continue
        if scope:
            out[f"{scope}.{short}"] = default
    return out


def xml_refresh_index(mapping: MappingIR) -> dict[str, str]:
    """Non-empty SnpVar refresh queries keyed by 'scope.name' (or 'name' when unscoped)."""
    out: dict[str, str] = {}
    for v in mapping.variables:
        scope, short = _var_scope_and_short(v)
        refresh = (v.get("refresh_query") or "").strip()
        if not short or not refresh:
            continue
        key = f"{scope}.{short}" if scope else short
        out[key] = refresh
    return out


def lookup_refreshed_var(
    var_ref: str,
    *,
    refresh_index: dict[str, str],
    project_name: str | None = None,
) -> tuple[str, str] | None:
    """Return (scoped_key, refresh_query) when var_ref resolves to a refreshed SnpVar.

    Follows ODI scope rules: `#GLOBAL.V` checks only `global.v`, `#PRJ.V` checks only `prj.v`,
    and unqualified `#V` checks `<project>.v` (never `global.v`) or unscoped `v`.
    """
    clean = var_ref.strip().lstrip("#:").lower()
    if not clean:
        return None
    qualifier, short = clean.split(".", 1) if "." in clean else (None, clean)
    if qualifier is not None:
        key = f"{qualifier}.{short}"
        query = refresh_index.get(key)
        return (key, query) if query is not None else None
    proj = (project_name or "").strip().lower() or None
    if proj is not None:
        key = f"{proj}.{short}"
        query = refresh_index.get(key)
        if query is not None:
            return (key, query)
    query = refresh_index.get(short)
    return (short, query) if query is not None else None


def resolve_refreshed_var_override(
    var_ref: str,
    *,
    overrides: dict[str, str],
    project_name: str | None = None,
) -> str | None:
    """Resolve the runtime dbt var name declared in refreshed_var_overrides for var_ref."""
    if not overrides:
        return None
    normalized = {k.strip().lstrip("#:").lower(): v.strip() for k, v in overrides.items()}
    clean = var_ref.strip().lstrip("#:").lower()
    if not clean:
        return None
    qualifier, short = clean.split(".", 1) if "." in clean else (None, clean)
    owner = qualifier or ((project_name or "").strip().lower() or None)
    hit = normalized.get(clean)
    if hit is None and owner is not None:
        hit = normalized.get(f"{owner}.{short}")
    return hit


def find_referenced_refreshed_vars(
    mapping: MappingIR,
    *,
    store: VariableStore | None = None,
) -> dict[str, str]:
    """Return {var_ref: refresh_query} for every refreshed variable referenced in mapping."""
    refresh_index = xml_refresh_index(mapping)
    if not refresh_index:
        return {}
    out: dict[str, str] = {}
    for var_ref in extract_referenced_vars(mapping, store=store):
        hit = lookup_refreshed_var(
            var_ref,
            refresh_index=refresh_index,
            project_name=mapping.project_name,
        )
        if hit is not None:
            out[var_ref] = hit[1]
    return out


def resolve_mapping_vars(
    mapping: MappingIR,
    store: VariableStore | None,
    *,
    var_defaults: dict[str, str] | None = None,
) -> tuple[dict[str, str], list[ConversionDiagnostic]]:
    """Resolve all referenced ODI variables and emit ODI-ING-002 (ERROR) for missing bindings.

    Order: --vars store (scoped), then overrides var_defaults (exact qualified key, or the short key
    for an unqualified reference), then SnpVar defaults of the owning scope. Refreshed variables
    without a static default are not flagged as ODI-ING-002 here; convert blocks them with
    ODI-GEN-007 unless refreshed_var_overrides declares how they are supplied at runtime.
    """
    resolved: dict[str, str] = {}
    diags: list[ConversionDiagnostic] = []
    xml_defaults = _xml_default_index(mapping)
    refresh_index = xml_refresh_index(mapping)
    override_defaults = {k.lstrip("#:").lower(): v for k, v in (var_defaults or {}).items()}
    project = (mapping.project_name or "").lower() or None

    for var_ref in extract_referenced_vars(mapping, store=store):
        clean = var_ref.lstrip("#:").lower()
        qualifier, short = clean.split(".", 1) if "." in clean else (None, clean)
        owner = qualifier or project
        val: str | None = None
        if store is not None:
            val = store.resolve(
                var_ref,
                project=mapping.project_name,
                folder=mapping.folder_name,
                package=mapping.package_name,
                mapping=mapping.mapping_name,
            )
        if val is None:
            val = override_defaults.get(clean)
            if val is None and owner is not None:
                val = override_defaults.get(f"{owner}.{short}")
        if val is None and owner is not None:
            val = xml_defaults.get(f"{owner}.{short}")

        if val is not None:
            resolved[var_ref] = val
        elif (
            lookup_refreshed_var(
                var_ref,
                refresh_index=refresh_index,
                project_name=mapping.project_name,
            )
            is not None
        ):
            continue
        else:
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-002",
                    source_artifact=mapping.artifact_id,
                    message=(
                        f"Missing ODI variable binding for '{var_ref}' "
                        f"(scope={owner or 'unknown project'}, mapping={mapping.mapping_name})."
                    ),
                )
            )
    return resolved, diags
