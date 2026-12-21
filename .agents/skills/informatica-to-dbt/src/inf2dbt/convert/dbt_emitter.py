"""Jinja2 template rendering, provenance headers, and human-edit overwrite protection."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from inf2dbt.core import escaping
from inf2dbt.core.io_safety import atomic_write_text
from inf2dbt.core.naming import NameRegistry
from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from inf2dbt.models.diagnostics import ConversionDiagnostic, EmittedFile, ErrorSeverity

if TYPE_CHECKING:
    from jinja2 import Environment


def _resolve_templates_dir() -> Path:
    repo_dir = Path(__file__).resolve().parents[3] / "assets" / "templates"
    if repo_dir.is_dir():
        return repo_dir
    pkg_dir = Path(__file__).resolve().parents[1] / "_assets" / "templates"
    if pkg_dir.is_dir():
        return pkg_dir
    return repo_dir


_TEMPLATES_DIR = _resolve_templates_dir()
_HASH_MARKER_RE = re.compile(
    r"^(?:--|#) inf2dbt-hash: (v2:)?([0-9a-f]{16})[ \t]*$", re.MULTILINE
)
_ANY_HASH_LINE_RE = re.compile(r"^(?:--|#) inf2dbt-hash:[ \t]*(.*)$", re.MULTILINE)
_HEADER_LINE_RE = re.compile(r"^(?:--|#) (?:Source: |Engine: |Complexity: |inf2dbt-hash: )")
_SQL_TAGS_RE = re.compile(r"tags=\[([^\]]*)\]")


@dataclass(frozen=True)
class ProvenanceHeader:
    has_hash_marker: bool
    hash_valid: bool
    hash_version: str = ""
    recorded_hash: str = ""
    folder: str = ""
    workflow: str = ""
    mapping: str = ""
    engine: str = ""
    source_sha256: str = ""


@dataclass
class WriteSummary:
    written: list[Path] = field(default_factory=list)
    unchanged: list[Path] = field(default_factory=list)
    skipped_human_edits: list[Path] = field(default_factory=list)
    preserved_seeds: list[Path] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


class UnsafeTemplateValueError(ValueError):
    """A value with a line break or control character reached a Python template unescaped."""


def _python_finalize(value: Any) -> Any:
    """Fail closed when a `{{ ... }}` in a Python template prints a multi-line value.

    Every export string must pass an escaping filter (py_str, py_literal, hash_comment) on its
    way into generated Python; a raw line break would start a new line of code.
    """
    if isinstance(value, str) and not escaping.is_one_line(value):
        raise UnsafeTemplateValueError(
            f"unescaped multi-line value in a Python template: {value[:80]!r}"
        )
    return value


def sql_comment_lines(text: Any) -> str:
    """Converter comment text as `--` comment lines in a dbt SQL file.

    Each line of `text` becomes one `-- ` line (a leading `--` is not doubled), with its text
    escaped by escaping.sql_comment, so no export name or message in it can end the comment
    or run Jinja.
    """
    out = []
    for line in str(text).split("\n"):
        body = line.strip()
        if body.startswith("--"):
            body = body[2:]
        out.append("-- " + escaping.sql_comment(body))
    return "\n".join(out)


def ref_call(model_name: str) -> str:
    """`ref('model')` Jinja code with the name written as a Jinja string literal (jinja_str)."""
    return "ref(" + escaping.jinja_str(model_name) + ")"


def source_call(source_name: str, table: str) -> str:
    """`source('source', 'table')` Jinja code with both names written with jinja_str."""
    return "source(" + escaping.jinja_str(source_name) + ", " + escaping.jinja_str(table) + ")"


def ref_jinja(model_name: str) -> str:
    """`{{ ref('model') }}` for dbt SQL, with the name written with jinja_str."""
    return "{{ " + ref_call(model_name) + " }}"


def source_jinja(source_name: str, table: str) -> str:
    """`{{ source('source', 'table') }}` for dbt SQL, with both names written with jinja_str."""
    return "{{ " + source_call(source_name, table) + " }}"


_ESCAPE_FILTERS = {
    "py_str": escaping.py_str,
    "py_literal": escaping.py_literal,
    "airflow_literal": escaping.airflow_literal,
    "hash_comment": escaping.hash_comment,
    "sql_comment": escaping.sql_comment,
    "sql_comment_lines": sql_comment_lines,
    "jinja_comment": escaping.jinja_comment,
    "jinja_text": escaping.jinja_text,
    "jinja_str": escaping.jinja_str,
    "sql_indent": escaping.indent_sql,
    "yaml_str": escaping.yaml_str,
    "dbt_yaml_str": escaping.dbt_yaml_str,
    "yaml_value": escaping.yaml_value,
    "dbt_yaml_value": escaping.dbt_yaml_value,
    "yaml_name": lambda text: escaping.yaml_str(text, plain_if_safe=True),
    "dbt_yaml_name": lambda text: escaping.dbt_yaml_str(text, plain_if_safe=True),
    "to_yaml_scalar": escaping.dbt_yaml_value,
}


def _build_template_env(templates_dir: str, *, python: bool) -> Environment:
    from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape

    env = Environment(
        autoescape=select_autoescape(
            enabled_extensions=("html", "htm", "xml"),
            default_for_string=False,
        ),
        loader=FileSystemLoader(templates_dir),
        undefined=StrictUndefined,
        trim_blocks=True,
        lstrip_blocks=True,
        keep_trailing_newline=True,
        finalize=_python_finalize if python else None,
    )
    env.filters.update(_ESCAPE_FILTERS)
    return env


@lru_cache(maxsize=16)
def _cached_template_env(templates_dir: str, *, python: bool) -> Environment:
    """Return a shared Jinja2 environment; callers must not mutate it."""
    return _build_template_env(templates_dir, python=python)


def get_template_env(*, python: bool = False) -> Environment:
    """Create the Jinja2 environment pointing at assets/templates/.

    The templates are trusted; the values rendered into them are not and go through the
    escaping filters. With `python`, any multi-line value that skips them fails the render.
    """
    return _build_template_env(str(_TEMPLATES_DIR), python=python)


def render_template(template_name: str, **context: Any) -> str:
    """Render a named Jinja2 template from assets/templates/."""
    env = _cached_template_env(str(_TEMPLATES_DIR), python=template_name.endswith(".py.j2"))
    return env.get_template(template_name).render(**context)


_DBT_TEXT_SUFFIXES = frozenset({".sql", ".yml", ".yaml"})


def escaped_jinja_diagnostics(
    files: Iterable[EmittedFile], *, source_artifact: str
) -> list[ConversionDiagnostic]:
    """INF-SEC-005 for each generated dbt file that carries export text with Jinja delimiters.

    The escaping functions write such text so that dbt prints it literally, but Jinja in an
    export is a sign of tampering or a broken export: a person reviews it before it ships.
    """
    out: list[ConversionDiagnostic] = []
    for ef in files:
        rel = ef.relative_path
        if rel.suffix.lower() not in _DBT_TEXT_SUFFIXES or not escaping.has_escaped_jinja(
            ef.content
        ):
            continue
        out.append(
            ConversionDiagnostic.from_code(
                "INF-SEC-005",
                source_artifact=source_artifact,
                target_path=rel,
                message=(
                    f"Blocked for review: '{rel}' carries export text with Jinja delimiters "
                    "('{' followed by '{', '%' or '#'), written escaped so dbt prints it "
                    "literally and runs none of it. Check the PowerCenter export for tampering, "
                    "then fix the name, literal or SQL in PowerCenter and export again."
                ),
            )
        )
    return out


def _comment_prefix(relative_path: Path) -> str:
    suffix = relative_path.suffix.lower()
    if suffix == ".sql":
        return "--"
    return "#"


def _comment_text(relative_path: Path, text: str) -> str:
    """Export text for a header comment: `--` in dbt SQL (rendered as Jinja), else `#`."""
    if relative_path.suffix.lower() == ".sql":
        return escaping.sql_comment(text)
    return escaping.hash_comment(text)


def compute_content_hash(body: str) -> str:
    """Return a 16-char SHA-256 fingerprint of normalized file content."""
    normalized = body.replace("\r\n", "\n").strip()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]


def attach_provenance_header(
    relative_path: Path,
    body: str,
    *,
    folder: str,
    workflow: str,
    mapping: str = "",
    complexity: str = "",
    engine: str = "deterministic",
    source_sha256: str = "",
) -> str:
    """Prepend filetype-safe provenance header and content hash to an emitted file.

    Folder, workflow and mapping names come from the export: each is escaped for the comment
    it lands in, so a name cannot end the comment, set a Python coding cookie or run Jinja.
    """
    prefix = _comment_prefix(relative_path)

    def esc(text: str) -> str:
        return _comment_text(relative_path, re.sub(r"\|+", " ", text))

    meta_parts = [f"folder={esc(folder)}", f"workflow={esc(workflow)}"]
    if mapping:
        meta_parts.append(f"mapping={esc(mapping)}")
    line1 = f"{prefix} Source: {' | '.join(meta_parts)}"

    detail_parts = []
    if complexity:
        detail_parts.append(f"Complexity: {esc(complexity)}")
    detail_parts.append(f"Engine: {esc(engine)}")
    if source_sha256:
        detail_parts.append(f"Source SHA256: {esc(source_sha256[:12])}")
    line2 = f"{prefix} {' | '.join(detail_parts)}"

    return with_provenance_lines(relative_path, [line1, line2], body)


def with_provenance_lines(relative_path: Path, header_lines: list[str], body: str) -> str:
    """Join header lines, a v2 hash marker over header and body, and the body."""
    prefix = _comment_prefix(relative_path)
    clean_body = strip_provenance_header(body).lstrip("\n")
    head = "".join(f"{ln}\n" for ln in header_lines)
    content_hash = compute_content_hash(head + clean_body)
    return f"{head}{prefix} inf2dbt-hash: v2:{content_hash}\n{clean_body}"


def strip_provenance_header(text: str) -> str:
    """Remove leading inf2dbt provenance lines (for example copied in by an LLM)."""
    lines = text.lstrip("\n").splitlines(keepends=True)
    idx = 0
    while idx < len(lines) and _HEADER_LINE_RE.match(lines[idx]):
        idx += 1
    return "".join(lines[idx:])


def is_generator_owned(text: str) -> bool:
    """True if text still matches its inf2dbt hash (nobody edited it since generation)."""
    match = _HASH_MARKER_RE.search(text)
    if not match:
        return False
    is_v2, stored_hash = match.group(1), match.group(2)
    body = text[match.end() :].lstrip("\n")
    covered = text[: match.start()] + body if is_v2 else body
    return compute_content_hash(covered) == stored_hash


def has_stale_provenance_hash(text: str) -> bool:
    """True if text carries an inf2dbt hash marker that no longer matches its content."""
    return _HASH_MARKER_RE.search(text) is not None and not is_generator_owned(text)


def parse_provenance_header(text: str) -> ProvenanceHeader:
    """Parse inf2dbt provenance metadata and verify the content hash marker."""
    match = _HASH_MARKER_RE.search(text)
    if match is not None:
        hash_version = "v2" if match.group(1) else "v1"
        recorded_hash = match.group(2)
        hash_valid = is_generator_owned(text)
        header_block = text[: match.start()]
    else:
        any_match = _ANY_HASH_LINE_RE.search(text)
        if any_match is None:
            return ProvenanceHeader(has_hash_marker=False, hash_valid=False)
        hash_version = ""
        recorded_hash = any_match.group(1).strip()
        hash_valid = False
        header_block = text[: any_match.start()]

    folder = ""
    workflow = ""
    mapping = ""
    engine = ""
    source_sha256 = ""

    for line in header_block.splitlines():
        if line.startswith("-- "):
            rest = line[3:]
        elif line.startswith("# "):
            rest = line[2:]
        else:
            continue

        if rest.startswith("Source: "):
            meta = escaping.unescape_jinja_text(rest[len("Source: ") :])
            for part in meta.split(" | "):
                key, sep, val = part.partition("=")
                if not sep:
                    continue
                k = key.strip()
                v = val.strip()
                if k == "folder":
                    folder = v
                elif k == "workflow":
                    workflow = v
                elif k == "mapping":
                    mapping = v
        elif rest.startswith(("Complexity: ", "Engine: ", "Source SHA256: ")):
            detail = escaping.unescape_jinja_text(rest)
            for part in detail.split(" | "):
                seg = part.strip()
                if seg.startswith("Engine: "):
                    engine = seg[len("Engine: ") :].strip()
                elif seg.startswith("Source SHA256: "):
                    source_sha256 = seg[len("Source SHA256: ") :].strip()

    return ProvenanceHeader(
        has_hash_marker=True,
        hash_valid=hash_valid,
        hash_version=hash_version,
        recorded_hash=recorded_hash,
        folder=folder,
        workflow=workflow,
        mapping=mapping,
        engine=engine,
        source_sha256=source_sha256,
    )


def _parse_source_line(text: str) -> dict[str, str]:
    first = text.splitlines()[0] if text else ""
    _, _, meta = first.partition("Source: ")
    meta = escaping.unescape_jinja_text(meta)
    pairs = (part.partition("=") for part in meta.split(" | ") if "=" in part)
    return {k.strip(): v.strip() for k, _, v in pairs}


def merge_equivalent_files(first: EmittedFile, second: EmittedFile) -> EmittedFile | None:
    """Merge two files for one path that differ only in provenance and dbt tags.

    A model shared by several workflows (for example one staging model per source table)
    is emitted once per workflow. Returns None when the bodies really differ.
    """
    body_a = strip_provenance_header(first.content)
    body_b = strip_provenance_header(second.content)
    if _SQL_TAGS_RE.sub("tags=[]", body_a) != _SQL_TAGS_RE.sub("tags=[]", body_b):
        return None
    tags: list[str] = []
    for body in (body_a, body_b):
        for match in _SQL_TAGS_RE.finditer(body):
            for tag in re.findall(r'"([^"]*)"', match.group(1)):
                if tag not in tags:
                    tags.append(tag)
    tags.sort()
    merged_body = _SQL_TAGS_RE.sub(
        lambda _m: "tags=[" + ", ".join(f'"{t}"' for t in tags) + "]", body_a, count=1
    )
    meta_a, meta_b = _parse_source_line(first.content), _parse_source_line(second.content)
    if not meta_a:
        return first.model_copy(update={"content": merged_body}) if body_a == body_b else None

    def _joined(key: str) -> str:
        vals = [v for v in (meta_a.get(key, ""), meta_b.get(key, "")) if v]
        parts = sorted({p for v in vals for p in v.split(",")})
        return ",".join(parts)

    folder = meta_a.get("folder", "") if meta_a.get("folder") == meta_b.get("folder") else "shared"
    mapping = meta_a.get("mapping", "") if meta_a.get("mapping") == meta_b.get("mapping") else ""
    engine_line = first.content.splitlines()[1]
    engine = engine_line.partition("Engine: ")[2].split(" | ")[0].strip() or "deterministic"
    content = attach_provenance_header(
        first.relative_path,
        merged_body,
        folder=folder,
        workflow=_joined("workflow"),
        mapping=mapping,
        engine=engine,
    )
    return first.model_copy(update={"content": content})


def merge_provenance_headers(
    relative_path: Path,
    texts: Sequence[str],
    merged_body: str,
) -> str:
    """Rebuild a deterministic provenance header combining workflows/folders across inputs."""
    metas = [_parse_source_line(text) for text in texts]
    wfs = sorted(
        {
            part.strip()
            for meta in metas
            for part in meta.get("workflow", "").split(",")
            if part.strip()
        }
    )
    folders = sorted(
        {meta.get("folder", "").strip() for meta in metas if meta.get("folder", "").strip()}
    )
    folder = folders[0] if len(folders) == 1 else "shared"
    return attach_provenance_header(
        relative_path,
        merged_body,
        folder=folder,
        workflow="*" if "*" in wfs else (",".join(wfs) or "workspace"),
        engine="deterministic",
    )


def _merge_workflow_provenance(
    relative_path: Path,
    existing_text: str,
    new_text: str,
    merged_body: str,
) -> str:
    """Rebuild provenance header combining workflow names from existing and new files."""
    return merge_provenance_headers(relative_path, (existing_text, new_text), merged_body)


def _normalize_selector_entry(entry: dict[str, Any]) -> dict[str, Any]:
    defn = entry.get("definition")
    if isinstance(defn, dict) and isinstance(defn.get("union"), list):
        items = defn["union"]
        if all(isinstance(it, dict) for it in items):
            sorted_union = sorted(
                items,
                key=lambda it: (str(it.get("method", "")), str(it.get("value", ""))),
            )
            return {**entry, "definition": {**defn, "union": sorted_union}}
    return entry


def merge_with_existing_project_files(
    base_dir: Path,
    files: dict[Path, EmittedFile],
    *,
    force: bool = False,
) -> tuple[dict[Path, EmittedFile], list[ConversionDiagnostic]]:
    """Merge multi-wave project YAML/SQL files with existing generator-owned files on disk.

    Preserves prior waves' selectors, dbt_project vars, shared source tables, shared mart
    schema entries, and shared staging model tags when converting workflows incrementally
    into the same --dbt-dir. Human-edited files (not generator-owned) are left untouched
    unless force=True so write_emitted_files can apply its overwrite guard.
    """
    root = base_dir.expanduser().resolve()
    merged: dict[Path, EmittedFile] = dict(files)
    diagnostics: list[ConversionDiagnostic] = []

    for rel_path, new_ef in list(files.items()):
        target = resolve_contained_path(root, rel_path)
        if target is None or not target.is_file():
            continue
        existing_text = target.read_text(encoding="utf-8")
        if existing_text == new_ef.content:
            continue
        if not is_generator_owned(existing_text) and not force:
            continue

        kind = new_ef.file_kind
        if kind in ("sql_model", "singular_test", "macro"):
            eq = merge_equivalent_files(
                EmittedFile(relative_path=rel_path, content=existing_text, file_kind=kind),
                new_ef,
            )
            if eq is not None:
                merged[rel_path] = eq
            continue

        if kind not in ("project_yml", "selectors_yml", "sources_yml", "schema_yml", "seeds_yml"):
            continue

        try:
            old_doc = load_yaml_strict(existing_text)
            new_doc = load_yaml_strict(new_ef.content)
        except (yaml.YAMLError, DuplicateKeyError):
            continue
        if not isinstance(old_doc, dict) or not isinstance(new_doc, dict):
            continue

        if kind == "project_yml":
            old_vars = old_doc.get("vars") if isinstance(old_doc.get("vars"), dict) else {}
            new_vars = new_doc.get("vars") if isinstance(new_doc.get("vars"), dict) else {}
            combined_vars: dict[str, Any] = dict(old_vars)
            for k, v in new_vars.items():
                if k in combined_vars and combined_vars[k] != v:
                    diagnostics.append(
                        ConversionDiagnostic.from_code(
                            "INF-GEN-020",
                            source_artifact=f"var:{k}",
                            target_path=rel_path,
                            severity=ErrorSeverity.WARNING,
                            message=(
                                f"Multi-wave merge updated dbt_project.yml var '{k}' from "
                                f"{combined_vars[k]!r} to {v!r}; pass --vars per run if "
                                "workflows require different values."
                            ),
                        )
                    )
                combined_vars[k] = v
            out_doc = dict(new_doc)
            if combined_vars:
                out_doc["vars"] = dict(sorted(combined_vars.items()))
            body = yaml.safe_dump(out_doc, sort_keys=False, allow_unicode=True)
            merged[rel_path] = new_ef.model_copy(
                update={
                    "content": _merge_workflow_provenance(
                        rel_path, existing_text, new_ef.content, body
                    )
                }
            )
        elif kind == "selectors_yml":
            by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("selectors") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        name = str(entry["name"])
                        by_name[name] = _normalize_selector_entry(entry)
            out_doc = {"selectors": [by_name[n] for n in sorted(by_name)]}
            body = yaml.safe_dump(out_doc, sort_keys=False, allow_unicode=True)
            merged[rel_path] = new_ef.model_copy(
                update={
                    "content": _merge_workflow_provenance(
                        rel_path, existing_text, new_ef.content, body
                    )
                }
            )
        elif kind == "sources_yml":
            src_by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for src in doc.get("sources") or []:
                    if not isinstance(src, dict) or not src.get("name"):
                        continue
                    sname = str(src["name"])
                    if sname not in src_by_name:
                        src_by_name[sname] = {**src, "tables": []}
                    existing_tables: dict[str, dict[str, Any]] = {
                        str(t["name"]): t
                        for t in src_by_name[sname].get("tables") or []
                        if isinstance(t, dict) and t.get("name")
                    }
                    for tbl in src.get("tables") or []:
                        if not isinstance(tbl, dict) or not tbl.get("name"):
                            continue
                        tname = str(tbl["name"])
                        if tname not in existing_tables:
                            existing_tables[tname] = tbl
                        else:
                            prev_tbl = existing_tables[tname]
                            prev_cols = prev_tbl.get("columns") or []
                            new_cols = tbl.get("columns") or []
                            if not new_cols and prev_cols:
                                existing_tables[tname] = {**tbl, "columns": prev_cols}
                            elif len(prev_cols) > len(new_cols) and "lookup" in str(
                                tbl.get("description", "")
                            ).lower():
                                existing_tables[tname] = prev_tbl
                            else:
                                existing_tables[tname] = tbl
                    src_by_name[sname]["tables"] = [
                        existing_tables[t] for t in sorted(existing_tables)
                    ]
            out_doc = {
                "version": new_doc.get("version", 2),
                "sources": [src_by_name[s] for s in sorted(src_by_name)],
            }
            body = yaml.safe_dump(out_doc, sort_keys=False, allow_unicode=True)
            merged[rel_path] = new_ef.model_copy(
                update={
                    "content": _merge_workflow_provenance(
                        rel_path, existing_text, new_ef.content, body
                    )
                }
            )
        elif kind == "schema_yml":
            m_by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("models") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        name = str(entry["name"])
                        m_by_name[name] = entry
            out_doc = {
                "version": new_doc.get("version", 2),
                "models": [m_by_name[n] for n in sorted(m_by_name)],
            }
            body = yaml.safe_dump(out_doc, sort_keys=False, allow_unicode=True)
            merged[rel_path] = new_ef.model_copy(
                update={
                    "content": _merge_workflow_provenance(
                        rel_path, existing_text, new_ef.content, body
                    )
                }
            )
        elif kind == "seeds_yml":
            s_by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("seeds") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        name = str(entry["name"])
                        s_by_name[name] = entry
            out_doc = {
                "version": new_doc.get("version", 2),
                "seeds": [s_by_name[n] for n in sorted(s_by_name)],
            }
            body = yaml.safe_dump(out_doc, sort_keys=False, allow_unicode=True)
            merged[rel_path] = new_ef.model_copy(
                update={
                    "content": _merge_workflow_provenance(
                        rel_path, existing_text, new_ef.content, body
                    )
                }
            )

    return merged, diagnostics


def is_safe_relative_path(relative_path: Path | str) -> bool:
    """Return True if a path is relative and has no '..', drive, or empty segments."""
    raw = str(relative_path)
    if not raw or "\x00" in raw or "\\" in raw:
        return False
    path = Path(raw)
    if path.is_absolute() or path.drive or path.anchor:
        return False
    return all(part not in ("..", "") for part in path.parts)


def resolve_contained_path(root: Path, relative_path: Path | str) -> Path | None:
    """Resolve root/relative_path; return None if it could escape root (also via symlinks)."""
    if not is_safe_relative_path(relative_path):
        return None
    target = (root / relative_path).resolve()
    if not target.is_relative_to(root) or target == root:
        return None
    return target


def write_emitted_files(
    base_dir: Path,
    files: list[EmittedFile],
    *,
    force: bool = False,
    source_artifact: str = "",
    registry: NameRegistry | None = None,
) -> WriteSummary:
    """Write EmittedFile objects safely without clobbering manual human edits or colliding.

    Registers every contained destination path in ``NameRegistry`` before writing so two
    emitted files targeting the same path (including case-only differences) fail closed with
    ``NameCollisionError`` rather than silently overwriting the first file.
    """
    root = base_dir.expanduser().resolve()
    summary = WriteSummary()
    output_registry = registry if registry is not None else NameRegistry(namespace="emitted_file")

    resolved_targets: list[tuple[EmittedFile, Path | None]] = []
    for idx, emitted in enumerate(files):
        target = resolve_contained_path(root, emitted.relative_path)
        if target is not None:
            rel_key = target.relative_to(root).as_posix()
            owner = f"{emitted.file_kind}[{idx}]:{emitted.relative_path.as_posix()}"
            output_registry.register(rel_key, owner)
        resolved_targets.append((emitted, target))

    for emitted, target in resolved_targets:
        if target is None:
            summary.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-SEC-003",
                    source_artifact=source_artifact or str(emitted.relative_path),
                    target_path=emitted.relative_path,
                    message=(
                        f"Refused to write '{emitted.relative_path}': the path is absolute, "
                        f"contains '..', or resolves outside '{root}'."
                    ),
                )
            )
            continue
        target.parent.mkdir(parents=True, exist_ok=True)

        if target.exists():
            existing_text = target.read_text(encoding="utf-8")
            if existing_text == emitted.content:
                summary.unchanged.append(target)
                continue

            if emitted.file_kind == "seed_csv":
                summary.preserved_seeds.append(target)
                summary.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-SED-003",
                        source_artifact=source_artifact or str(emitted.relative_path),
                        target_path=emitted.relative_path,
                        message=(
                            f"Preserved existing user-supplied seed CSV "
                            f"'{emitted.relative_path}' without overwriting."
                        ),
                    )
                )
                continue

            is_human_edited = not is_generator_owned(existing_text)

            if is_human_edited and not force:
                summary.skipped_human_edits.append(target)
                summary.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-001",
                        source_artifact=source_artifact or str(emitted.relative_path),
                        target_path=emitted.relative_path,
                        severity=ErrorSeverity.WARNING,
                        message=(
                            f"Refused to overwrite manually edited file '{emitted.relative_path}'; "
                            "pass --force to replace."
                        ),
                    )
                )
                continue

        atomic_write_text(target, emitted.content, encoding="utf-8")
        summary.written.append(target)

    return summary
