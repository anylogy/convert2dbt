"""Jinja2 template renderer, provenance overwrite protection, and path containment (ODI-SEC-003)."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.core import escaping
from odi2dbt.core.io_safety import atomic_write_text
from odi2dbt.core.naming import NameRegistry
from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.proposal import HierarchyProposal

if TYPE_CHECKING:
    from jinja2 import Environment

_HASH_PLACEHOLDER = "__CONTENT_HASH_PLACEHOLDER__"
_HASH_LINE_RE = re.compile(r"^(?:--|#) Content-SHA256:\s*([0-9a-f]{64})\s*$", re.MULTILINE)
_ANY_HASH_LINE_RE = re.compile(r"^(?:--|#) Content-SHA256:[ \t]*(.*)$", re.MULTILINE)


@dataclass(frozen=True)
class ProvenanceHeader:
    has_hash_marker: bool
    hash_valid: bool
    recorded_hash: str = ""
    folder: str = ""
    package: str = ""
    mapping: str = ""
    reusable_mapping: str = ""
    datastore: str = ""
    source_sha256: str = ""


class PathContainmentError(ValueError):
    """Raised when an emitted relative path escapes its target root directory (ODI-SEC-003)."""

    def __init__(self, diagnostic: ConversionDiagnostic) -> None:
        super().__init__(diagnostic.message)
        self.diagnostic = diagnostic


def _resolve_templates_dir() -> Path:
    src_candidate = Path(__file__).resolve().parents[3] / "assets" / "templates"
    if src_candidate.is_dir():
        return src_candidate
    wheel_candidate = Path(__file__).resolve().parents[1] / "_assets" / "templates"
    if wheel_candidate.is_dir():
        return wheel_candidate
    raise FileNotFoundError(
        f"Templates directory not found at '{src_candidate}' or '{wheel_candidate}'."
    )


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


DBT_SQL_TEST_ARGS = frozenset({"expression"})


def _dbt_test_arg(value: Any, arg_name: Any) -> str:
    """YAML for one generic-test argument in a dbt YAML file."""
    if str(arg_name) in DBT_SQL_TEST_ARGS:
        return escaping.yaml_value(value)
    return escaping.dbt_yaml_value(value)


_DOTTED_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)+")


def _yaml_name(text: Any, *, dbt: bool) -> str:
    """A YAML key or name: plain when it is an identifier, else quoted and escaped."""
    value = str(text)
    if _DOTTED_NAME_RE.fullmatch(value):
        return value
    if dbt:
        return escaping.dbt_yaml_str(value, plain_if_safe=True)
    return escaping.yaml_str(value, plain_if_safe=True)


_ESCAPE_FILTERS = {
    "py_str": escaping.py_str,
    "py_literal": escaping.py_literal,
    "airflow_literal": escaping.airflow_literal,
    "hash_comment": escaping.hash_comment,
    "sql_comment": escaping.sql_comment,
    "jinja_comment": escaping.jinja_comment,
    "jinja_text": escaping.jinja_text,
    "jinja_str": escaping.jinja_str,
    "jinja_list": lambda items: "[" + ", ".join(escaping.jinja_str(i) for i in items) + "]",
    "yaml_str": escaping.yaml_str,
    "dbt_yaml_str": escaping.dbt_yaml_str,
    "yaml_value": escaping.yaml_value,
    "dbt_yaml_value": escaping.dbt_yaml_value,
    "yaml_name": lambda text: _yaml_name(text, dbt=False),
    "dbt_yaml_name": lambda text: _yaml_name(text, dbt=True),
    "dbt_test_arg": _dbt_test_arg,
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
    return _build_template_env(str(_resolve_templates_dir()), python=python)


def render_template(template_name: str, **context: Any) -> str:
    """Render a named Jinja2 template from assets/templates/."""
    env = _cached_template_env(
        str(_resolve_templates_dir()), python=template_name.endswith(".py.j2")
    )
    return env.get_template(template_name).render(**context)


def provenance_name(value: str | None, *, sql: bool = True) -> str:
    """An export name as written in a `Source:` header comment.

    One line, no `|` (the header separator), and escaped for the comment it lands in: `--` in
    dbt SQL (dbt renders comments as Jinja), `#` elsewhere. Compare header text with the
    result of this function, never with the raw name.
    """
    text = re.sub(r"\|+", " ", value or "-")
    return escaping.sql_comment(text) if sql else escaping.hash_comment(text)


_DBT_TEXT_SUFFIXES = frozenset({".sql", ".yml", ".yaml"})


def _sec008(source_artifact: str, target_path: str | None, where: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        "ODI-SEC-008",
        source_artifact=source_artifact,
        target_path=target_path,
        message=(
            f"Blocked for review: {where} carries export text with Jinja delimiters "
            "('{' followed by '{', '%' or '#'), written escaped so dbt prints it literally and "
            "runs none of it. Check the ODI export for tampering, then fix the name, expression "
            "or SQL in ODI and export again."
        ),
    )


def escaped_jinja_diagnostics(
    files: Iterable[GeneratedFile], *, source_artifact: str
) -> list[ConversionDiagnostic]:
    """ODI-SEC-008 for each generated dbt file that carries export text with Jinja delimiters.

    The escaping functions write such text so that dbt prints it literally, but Jinja in an
    export is a sign of tampering or a broken export: a person reviews it before it ships.
    """
    out: list[ConversionDiagnostic] = []
    for gf in files:
        rel = Path(gf.relative_path)
        if rel.suffix.lower() not in _DBT_TEXT_SUFFIXES or not escaping.has_escaped_jinja(
            gf.content
        ):
            continue
        out.append(_sec008(source_artifact, rel.as_posix(), f"'{rel.as_posix()}'"))
    return out


def _has_jinja_delimiters(value: Any, *, dbt_sql: bool = False) -> bool:
    if isinstance(value, str):
        if dbt_sql:
            return escaping.has_escaped_jinja(value)
        return escaping.jinja_text(value) != value
    if isinstance(value, dict):
        return any(
            _has_jinja_delimiters(k)
            or _has_jinja_delimiters(v, dbt_sql=dbt_sql or str(k) in DBT_SQL_TEST_ARGS)
            for k, v in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_has_jinja_delimiters(v, dbt_sql=dbt_sql) for v in value)
    return False


def shared_jinja_diagnostics(
    payload: Any, *, source_artifact: str, what: str
) -> list[ConversionDiagnostic]:
    """ODI-SEC-008 when export text bound for project-wide dbt YAML has Jinja delimiters.

    Project YAML (sources, models, selectors, vars) is merged from many mappings in the CLI;
    this check blocks the mapping that brings the text, not every mapping in the run.
    """
    if not _has_jinja_delimiters(payload):
        return []
    return [_sec008(source_artifact, None, what)]


def unescape_loaded_yaml(value: Any, *, _key: str | None = None) -> Any:
    """Undo jinja_text on strings read back from a generated dbt YAML file.

    Merges re-render loaded entries through the escaping filters, so each value must be the
    original export text again, or it would be escaped twice. Test arguments that hold dbt SQL
    (DBT_SQL_TEST_ARGS) stay as they are: they are written without a second escape.
    """
    if isinstance(value, str):
        return value if _key in DBT_SQL_TEST_ARGS else escaping.unescape_jinja_text(value)
    if isinstance(value, dict):
        return {
            unescape_loaded_yaml(k): unescape_loaded_yaml(v, _key=str(k)) for k, v in value.items()
        }
    if isinstance(value, list):
        return [unescape_loaded_yaml(v, _key=_key) for v in value]
    return value


def stamp_content_hash(content: str) -> str:
    """Compute SHA-256 over content with placeholder and stamp Content-SHA256 header."""
    if _HASH_PLACEHOLDER not in content:
        return content
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return content.replace(_HASH_PLACEHOLDER, digest, 1)


def is_human_edited(existing_path: Path) -> bool:
    """Return True if an existing file was manually modified after odi2dbt emitted it."""
    if not existing_path.exists():
        return False
    text = existing_path.read_text(encoding="utf-8", errors="replace")
    match = _HASH_LINE_RE.search(text)
    if not match:
        return True
    recorded = match.group(1)
    reconstructed = text.replace(recorded, _HASH_PLACEHOLDER, 1)
    actual = hashlib.sha256(reconstructed.encode("utf-8")).hexdigest()
    return actual != recorded


def has_stale_content_hash(text: str) -> bool:
    """True if text carries a Content-SHA256 header that no longer matches its content."""
    match = _HASH_LINE_RE.search(text)
    if not match:
        return False
    recorded = match.group(1)
    reconstructed = text.replace(recorded, _HASH_PLACEHOLDER, 1)
    return hashlib.sha256(reconstructed.encode("utf-8")).hexdigest() != recorded


def parse_provenance_header(text: str) -> ProvenanceHeader:
    """Parse odi2dbt provenance metadata and verify the Content-SHA256 header."""
    match = _HASH_LINE_RE.search(text)
    if match is not None:
        recorded_hash = match.group(1)
        reconstructed = text[: match.start(1)] + _HASH_PLACEHOLDER + text[match.end(1) :]
        hash_valid = hashlib.sha256(reconstructed.encode("utf-8")).hexdigest() == recorded_hash
        header_block = text[: match.start()]
    else:
        any_match = _ANY_HASH_LINE_RE.search(text)
        if any_match is None:
            return ProvenanceHeader(has_hash_marker=False, hash_valid=False)
        recorded_hash = any_match.group(1).strip()
        hash_valid = False
        header_block = text[: any_match.start()]

    folder = ""
    package = ""
    mapping = ""
    reusable_mapping = ""
    datastore = ""
    source_sha256 = ""

    for line in header_block.splitlines():
        if line.startswith("--"):
            rest = line[2:].lstrip(" \t")
        elif line.startswith("#"):
            rest = line[1:].lstrip(" \t")
        else:
            continue

        if not rest.startswith("Source:"):
            continue
        meta = escaping.unescape_jinja_text(rest[len("Source:") :].strip())
        for part in meta.split(" | "):
            seg = part.strip()
            if seg.startswith("SHA256:"):
                val = seg[len("SHA256:") :].strip()
                source_sha256 = "" if val == "-" else val
            elif seg.startswith("Source SHA256:"):
                val = seg[len("Source SHA256:") :].strip()
                source_sha256 = "" if val == "-" else val
            else:
                key, sep, val = seg.partition("=")
                if not sep:
                    continue
                k = key.strip()
                v = val.strip()
                if k == "folder":
                    folder = v
                elif k == "package":
                    package = "" if v == "-" else v
                elif k == "mapping":
                    mapping = v
                elif k == "reusable_mapping":
                    reusable_mapping = v
                elif k == "datastore":
                    datastore = v

    return ProvenanceHeader(
        has_hash_marker=True,
        hash_valid=hash_valid,
        recorded_hash=recorded_hash,
        folder=folder,
        package=package,
        mapping=mapping,
        reusable_mapping=reusable_mapping,
        datastore=datastore,
        source_sha256=source_sha256,
    )


def safe_resolve_target(root_dir: Path, relative_path: Path, *, source_artifact: str = "-") -> Path:
    """Resolve root_dir / relative_path and block path traversal or symlink escapes (ODI-SEC-003)."""
    root_resolved = root_dir.expanduser().resolve()
    if relative_path.is_absolute() or ".." in relative_path.parts:
        diag = ConversionDiagnostic.from_code(
            "ODI-SEC-003",
            source_artifact=source_artifact,
            target_path=str(relative_path),
            message=f"Blocked path traversal attempt outside '{root_resolved}': '{relative_path}'.",
        )
        raise PathContainmentError(diag)

    candidate = root_resolved / relative_path
    check = candidate
    while check != root_resolved and check != check.parent:
        if check.is_symlink():
            target = check.resolve()
            try:
                target.relative_to(root_resolved)
            except ValueError as exc:
                diag = ConversionDiagnostic.from_code(
                    "ODI-SEC-003",
                    source_artifact=source_artifact,
                    target_path=str(relative_path),
                    message=f"Blocked symlink escape outside '{root_resolved}': '{check}' -> '{target}'.",
                )
                raise PathContainmentError(diag) from exc
        check = check.parent

    resolved_candidate = candidate.resolve()
    try:
        resolved_candidate.relative_to(root_resolved)
    except ValueError as exc:
        diag = ConversionDiagnostic.from_code(
            "ODI-SEC-003",
            source_artifact=source_artifact,
            target_path=str(relative_path),
            message=f"Resolved output path '{resolved_candidate}' escapes target root '{root_resolved}'.",
        )
        raise PathContainmentError(diag) from exc
    return resolved_candidate


@dataclass
class EmitSummary:
    files_written: list[Path] = field(default_factory=list)
    files_unchanged: list[Path] = field(default_factory=list)
    files_skipped_human_edit: list[Path] = field(default_factory=list)
    files_preserved_seeds: list[Path] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def emit_files(
    root_dir: Path,
    files: list[GeneratedFile],
    *,
    force: bool = False,
    source_artifact: str = "-",
    name_registry: NameRegistry | None = None,
) -> EmitSummary:
    """Write generated files safely under root_dir with path-containment, collision, and overwrite protection."""
    summary = EmitSummary()
    root_resolved = root_dir.expanduser().resolve()
    root_resolved.mkdir(parents=True, exist_ok=True)
    owner = source_artifact.strip() or "-"

    batch_registry = NameRegistry(case_insensitive=True)
    planned: list[tuple[GeneratedFile, Path, str]] = []
    for gf in files:
        try:
            dest = safe_resolve_target(root_resolved, gf.relative_path, source_artifact=source_artifact)
        except PathContainmentError as exc:
            summary.diagnostics.append(exc.diagnostic)
            continue

        rel_posix = dest.relative_to(root_resolved).as_posix()
        batch_registry.register(rel_posix, f"{owner}:{Path(gf.relative_path).as_posix()}")
        if name_registry is not None:
            existing_owner = name_registry.owner_of(rel_posix)
            if existing_owner is not None and existing_owner != owner:
                name_registry.register(rel_posix, owner)
        planned.append((gf, dest, rel_posix))

    if name_registry is not None:
        for _gf, _dest, rel_posix in planned:
            name_registry.register(rel_posix, owner)

    for gf, dest, _rel_posix in planned:
        stamped = stamp_content_hash(gf.content)
        if dest.exists():
            current = dest.read_text(encoding="utf-8", errors="replace")
            if current == stamped:
                summary.files_unchanged.append(dest)
                continue
            if gf.file_kind == "seed_csv":
                summary.files_preserved_seeds.append(dest)
                summary.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "ODI-SED-003",
                        source_artifact=source_artifact,
                        target_path=str(gf.relative_path),
                        message=(
                            f"Preserved existing user-supplied seed CSV '{gf.relative_path}' "
                            "without overwriting."
                        ),
                    )
                )
                continue
            if not force and is_human_edited(dest):
                summary.files_skipped_human_edit.append(dest)
                continue

        atomic_write_text(dest, stamped, encoding="utf-8")
        summary.files_written.append(dest)

    return summary


def build_dbt_project_scaffold_files(
    proposals: HierarchyProposal | list[HierarchyProposal],
    *,
    project_name: str = "odi_migrated",
    profile_name: str = "corporate_dwh",
    packages_mode: str = "local",
    vars_dict: dict[str, Any] | None = None,
    skip_selectors: Collection[str] = (),
) -> list[GeneratedFile]:
    """Build dbt_project.yml, packages.yml (air-gapped local default), and selectors.yml.

    Pass approved proposals: selectors.yml is the deterministically sorted union of their selectors.
    """
    raw_props = proposals if isinstance(proposals, list) else [proposals]
    props = sorted(raw_props, key=lambda p: (p.artifact_id, p.proposal_id))
    fqn_by_name: dict[str, str] = {}
    for prop in props:
        for model in prop.models:
            parts = Path(model.relative_path).with_suffix("").parts
            if parts and parts[0] == "models":
                parts = parts[1:]
            if parts:
                fqn_by_name.setdefault(model.model_name, ".".join((project_name, *parts)))
        for snap in prop.snapshots:
            parts = Path(snap.relative_path).with_suffix("").parts
            if parts and parts[0] == "snapshots":
                parts = parts[1:]
            if parts:
                fqn_by_name.setdefault(snap.snapshot_name, ".".join((project_name, *parts, snap.snapshot_name)))

    skip_sel_lower = {s.strip().lower() for s in skip_selectors if s and s.strip()}
    selectors: dict[str, object] = {}
    selector_registry = NameRegistry(case_insensitive=True)
    for prop in props:
        for sel in prop.selectors:
            if sel.name.strip().lower() in skip_sel_lower:
                continue
            selector_registry.register(sel.name, prop.artifact_id)
            resolved_models = sorted(dict.fromkeys(fqn_by_name.get(m, m) for m in sel.models))
            selectors[sel.name] = sel.model_copy(update={"models": resolved_models})
    sorted_vars = dict(sorted((vars_dict or {}).items()))
    dbt_project_yml = render_template(
        "dbt_project.yml.j2",
        project_name=project_name,
        profile_name=profile_name,
        vars=sorted_vars,
    )
    packages_yml = render_template("packages.yml.j2", packages_mode=packages_mode)
    selectors_yml = render_template("selectors.yml.j2", selectors=[selectors[k] for k in sorted(selectors)])

    return [
        GeneratedFile(relative_path=Path("dbt_project.yml"), content=dbt_project_yml, file_kind="schema_yml"),
        GeneratedFile(relative_path=Path("packages.yml"), content=packages_yml, file_kind="schema_yml"),
        GeneratedFile(relative_path=Path("selectors.yml"), content=selectors_yml, file_kind="schema_yml"),
    ]


def _parse_schema_columns(raw_columns: Any) -> list[dict[str, Any]]:
    from odi2dbt.convert.legacy_tests import parse_yaml_test_entry, sort_column_tests

    cols: list[dict[str, Any]] = []
    for c in raw_columns or []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        col_tests = sort_column_tests(
            [
                t
                for raw in (c.get("data_tests") or c.get("tests") or [])
                if (t := parse_yaml_test_entry(raw)) is not None
            ]
        )
        cols.append(
            {
                "name": str(c["name"]),
                "quote": bool(c.get("quote", False)),
                "data_type": str(c.get("data_type") or ""),
                "tests": col_tests,
            }
        )
    return cols


def _parse_source_table_entry(tbl: dict[str, Any]) -> dict[str, Any]:
    from odi2dbt.convert.legacy_tests import deduplicate_tests, parse_yaml_test_entry

    quoting = tbl.get("quoting")
    quote_ident = bool(quoting.get("identifier", False)) if isinstance(quoting, dict) else False
    table_tests = deduplicate_tests(
        [
            t
            for raw in (tbl.get("data_tests") or tbl.get("tests") or [])
            if (t := parse_yaml_test_entry(raw)) is not None
        ]
    )
    cols = _parse_schema_columns(tbl.get("columns"))
    return {
        "name": str(tbl["name"]),
        "identifier": str(tbl.get("identifier") or tbl["name"]),
        "quote_identifier": quote_ident,
        "data_tests": table_tests,
        "columns": cols,
    }


def _parse_model_schema_entry(entry: dict[str, Any]) -> dict[str, Any]:
    from odi2dbt.convert.legacy_tests import deduplicate_tests, parse_yaml_test_entry

    cfg = entry.get("config")
    contract = cfg.get("contract") if isinstance(cfg, dict) else None
    enforced = bool(contract.get("enforced")) if isinstance(contract, dict) else False
    model_tests = deduplicate_tests(
        [
            t
            for raw in (entry.get("data_tests") or entry.get("tests") or [])
            if (t := parse_yaml_test_entry(raw)) is not None
        ]
    )
    unique_comb: list[str] = []
    for test in model_tests:
        if isinstance(test, dict) and "dbt_utils.unique_combination_of_columns" in test:
            spec = test["dbt_utils.unique_combination_of_columns"]
            if isinstance(spec, dict) and not unique_comb:
                unique_comb = [str(c) for c in (spec.get("combination_of_columns") or [])]
    cols = _parse_schema_columns(entry.get("columns"))
    return {
        "name": str(entry["name"]),
        "description": str(entry.get("description") or ""),
        "contract_enforced": enforced,
        "columns": cols,
        "data_tests": model_tests,
        "unique_combination": unique_comb,
    }


def _parse_selector_entry(entry: dict[str, Any]) -> dict[str, Any]:
    defn = entry.get("definition")
    union_items = defn.get("union") if isinstance(defn, dict) else None
    models = sorted(
        dict.fromkeys(
            str(item["value"])
            for item in (union_items or [])
            if isinstance(item, dict) and item.get("value")
        )
    )
    return {
        "name": str(entry["name"]),
        "description": str(entry.get("description") or ""),
        "models": models,
    }


def _parse_seed_entry(entry: dict[str, Any]) -> dict[str, Any]:
    cfg = entry.get("config") if isinstance(entry.get("config"), dict) else {}
    delimiter = str(cfg.get("delimiter") or ",")
    col_types = cfg.get("column_types") if isinstance(cfg.get("column_types"), dict) else {}
    columns = [{"name": str(k), "data_type": str(v)} for k, v in col_types.items()]
    return {
        "name": str(entry["name"]),
        "description": str(entry.get("description") or ""),
        "delimiter": delimiter,
        "columns": columns,
    }


def merge_with_existing_project_files(
    root_dir: Path,
    files: list[GeneratedFile],
    *,
    force: bool = False,
) -> tuple[list[GeneratedFile], list[ConversionDiagnostic]]:
    """Merge shared project YAML files with existing generator-owned files on disk.

    Preserves prior waves' dbt_project.yml vars, selectors.yml entries, source tables, and
    mart model contracts when converting single mappings incrementally into the same --dbt-dir.
    Merged entries are sorted deterministically so output is byte-identical regardless of run order.
    Human-edited files are left untouched unless force=True so emit_files applies its guard.
    """
    root = root_dir.expanduser().resolve()
    merged: list[GeneratedFile] = []
    diagnostics: list[ConversionDiagnostic] = []

    for gf in files:
        rel = Path(gf.relative_path)
        is_project = rel == Path("dbt_project.yml")
        is_selectors = rel == Path("selectors.yml")
        is_sources = gf.file_kind == "source_yml"
        is_models = gf.file_kind == "schema_yml" and rel.name.endswith("__models.yml")
        is_seeds = gf.file_kind == "seeds_yml"
        if not (is_project or is_selectors or is_sources or is_models or is_seeds):
            merged.append(gf)
            continue

        try:
            dest = safe_resolve_target(root, rel, source_artifact="project")
        except PathContainmentError:
            merged.append(gf)
            continue

        if not dest.is_file():
            merged.append(gf)
            continue
        if not force and is_human_edited(dest):
            merged.append(gf)
            continue

        existing_text = dest.read_text(encoding="utf-8", errors="replace")
        if existing_text == stamp_content_hash(gf.content):
            merged.append(gf)
            continue

        try:
            old_doc = unescape_loaded_yaml(load_yaml_strict(existing_text))
            new_doc = unescape_loaded_yaml(load_yaml_strict(gf.content))
        except (yaml.YAMLError, DuplicateKeyError):
            merged.append(gf)
            continue
        if not isinstance(old_doc, dict) or not isinstance(new_doc, dict):
            merged.append(gf)
            continue

        if is_project:
            old_vars = old_doc.get("vars") if isinstance(old_doc.get("vars"), dict) else {}
            new_vars = new_doc.get("vars") if isinstance(new_doc.get("vars"), dict) else {}
            combined_vars: dict[str, Any] = {str(k): v for k, v in old_vars.items()}
            for k, v in sorted(new_vars.items(), key=lambda kv: str(kv[0])):
                ks = str(k)
                if ks in combined_vars and combined_vars[ks] != v:
                    diagnostics.append(
                        ConversionDiagnostic.from_code(
                            "ODI-GEN-012",
                            source_artifact=f"var:{ks}",
                            target_path=str(rel),
                            severity=ErrorSeverity.WARNING,
                            message=(
                                f"Incremental convert updated dbt_project.yml var '{ks}' from "
                                f"{combined_vars[ks]!r} to {v!r}; set var_defaults in overrides.yml "
                                "if mappings require different values."
                            ),
                        )
                    )
                combined_vars[ks] = v
            content = render_template(
                "dbt_project.yml.j2",
                project_name=str(new_doc.get("name") or old_doc.get("name") or "odi_migrated"),
                profile_name=str(new_doc.get("profile") or old_doc.get("profile") or "corporate_dwh"),
                vars=dict(sorted(combined_vars.items())),
            )
            merged.append(GeneratedFile(relative_path=rel, content=content, file_kind=gf.file_kind))
        elif is_selectors:
            by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("selectors") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        parsed = _parse_selector_entry(entry)
                        by_name[parsed["name"]] = parsed
            content = render_template(
                "selectors.yml.j2",
                selectors=[by_name[k] for k in sorted(by_name)],
            )
            merged.append(GeneratedFile(relative_path=rel, content=content, file_kind=gf.file_kind))
        elif is_sources:
            old_srcs = [s for s in (old_doc.get("sources") or []) if isinstance(s, dict) and s.get("name")]
            new_srcs = [s for s in (new_doc.get("sources") or []) if isinstance(s, dict) and s.get("name")]
            if not old_srcs or not new_srcs:
                merged.append(gf)
                continue
            old_src, new_src = old_srcs[0], new_srcs[0]
            source_schema = str(new_src.get("name") or old_src.get("name"))
            old_label = str(old_src.get("description") or "").removeprefix("ODI 12c source model ").strip()
            new_label = str(new_src.get("description") or "").removeprefix("ODI 12c source model ").strip()
            labels = sorted({lbl for lbl in (old_label, new_label) if lbl})
            source_model_label = labels[0] if labels else source_schema

            tables_by_name: dict[str, dict[str, Any]] = {}
            for tbl in old_src.get("tables") or []:
                if isinstance(tbl, dict) and tbl.get("name"):
                    parsed = _parse_source_table_entry(tbl)
                    tables_by_name[parsed["name"]] = parsed
            for tbl in new_src.get("tables") or []:
                if isinstance(tbl, dict) and tbl.get("name"):
                    parsed = _parse_source_table_entry(tbl)
                    prev = tables_by_name.get(parsed["name"])
                    if prev is not None and not parsed["columns"] and prev["columns"]:
                        parsed = {**parsed, "columns": prev["columns"]}
                    tables_by_name[parsed["name"]] = parsed
            content = render_template(
                "sources.yml.j2",
                source_schema=source_schema,
                source_model_label=source_model_label,
                tables=[tables_by_name[k] for k in sorted(tables_by_name)],
            )
            merged.append(GeneratedFile(relative_path=rel, content=content, file_kind=gf.file_kind))
        elif is_models:
            models_by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("models") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        parsed = _parse_model_schema_entry(entry)
                        models_by_name[parsed["name"]] = parsed
            content = render_template(
                "models.yml.j2",
                models=[models_by_name[k] for k in sorted(models_by_name)],
            )
            merged.append(GeneratedFile(relative_path=rel, content=content, file_kind=gf.file_kind))
        elif is_seeds:
            seeds_by_name: dict[str, dict[str, Any]] = {}
            for doc in (old_doc, new_doc):
                for entry in doc.get("seeds") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        parsed = _parse_seed_entry(entry)
                        seeds_by_name[parsed["name"]] = parsed
            content = render_template(
                "seeds.yml.j2",
                seeds=[seeds_by_name[k] for k in sorted(seeds_by_name)],
            )
            merged.append(GeneratedFile(relative_path=rel, content=content, file_kind=gf.file_kind))

    return merged, diagnostics
