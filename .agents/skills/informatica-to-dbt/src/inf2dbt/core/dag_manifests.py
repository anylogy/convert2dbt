"""dbt manifest slices for the generated Airflow DAGs (#90). Keep the copies in step.

Each generated DAG declares, in module constants, the dbt models that each Cosmos group runs
and the shared staging views that the group reads::

    DAG_ID = "odi_load_sales"
    DBT_MANIFEST_SLICES = {"dbt_load_sales": {"models": ["sales"], "reads": ["stg_src__sales"]}}

After `dbt parse`, ``build_slices`` reads those declarations and `target/manifest.json`, and
returns one small manifest per group (``slice_file_name``) and ``shared_staging.json``.
Each DAG file loads only its own slices, so its parse time does not grow with the estate.

The slices fail closed. A group gets a blocked slice, which the DAG refuses at import, when:

- a declared model is not in the manifest, is ephemeral, or is not a model or snapshot;
- a model file differs from the manifest (the manifest is older than the project files);
- a model is a task in two groups (two DAGs would build the same table or view);
- the group needs a model that no group builds and that it does not read;
- the group reads a view that cannot be built once (``held_back``), or that a group builds;
- a file that the slice depends on is newer than the manifest (``dbt parse`` did not see it).

Ephemeral models are not tasks: the slice joins the dependencies through them. An ephemeral
model with data tests stays in the slice, so that Cosmos still renders and runs its tests.

A shared staging view is built once per deployment by the shared staging DAG, not by each
DAG that reads it. ``shared_staging.json`` lists each such view with a version (a hash of
what decides its DDL). A view is held back when it is not a view, reads something other than
sources, has data tests, uses ``var``/``env_var``, or has a TODO placeholder.

Each file records the SHA-256 of the files it depends on (``dbt_project.yml`` too), which the
DAGs compare at import, and a ``content_sha256`` seal over its own content: a slice edited by
hand is refused like a generated file whose ``Content-SHA256`` header no longer matches.

Only the standard library is used, so the same file serves both skills.
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import shutil
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

SLICE_DIR_NAME = "dag_manifests"
SHARED_STAGING_FILE = "shared_staging.json"
DAG_ID_CONSTANT = "DAG_ID"
SLICES_CONSTANT = "DBT_MANIFEST_SLICES"
SLICE_KEY = "dag_slice"
SEAL_KEY = "content_sha256"
PROJECT_FILE = "dbt_project.yml"

_NAME_RE = re.compile(r"^\w[\w.-]{0,249}$", re.ASCII)
_MODEL_NAME_RE = re.compile(r"^\w{1,200}$", re.ASCII)
_TODO_RE = re.compile(r"TODO\((?:odi2dbt|inf2dbt)\)", re.IGNORECASE)
_RUNTIME_VALUE_RE = re.compile(r"\b(?:env_)?var\s*\(")
_TASK_TYPES = frozenset({"model", "snapshot"})


@dataclass(frozen=True)
class GroupSpec:
    """One Cosmos group of a generated DAG, as its DAG file declares it."""

    dag_id: str
    group_id: str
    models: tuple[str, ...]
    reads: tuple[str, ...]
    dag_file: str

    @property
    def key(self) -> str:
        return f"{self.dag_id}.{self.group_id}"


@dataclass(frozen=True)
class Problem:
    """Why a DAG file, group or shared view cannot run; ``dag_file`` is a label."""

    dag_file: str
    group: str | None
    message: str


@dataclass
class SliceResult:
    """Slice files by name, and the problems found. Blocked groups get a blocked slice."""

    files: dict[str, dict[str, Any]] = field(default_factory=dict)
    problems: list[Problem] = field(default_factory=list)
    groups: int = 0
    blocked_groups: int = 0
    shared_views: int = 0
    held_back_views: int = 0


def seal_digest(data: Mapping[str, Any]) -> str:
    """SHA-256 of a slice file's content with its seal left empty.

    The DAG templates compute the same digest at import (``_slice_seal_ok``): canonical JSON,
    sorted keys, no spaces, ASCII only.
    """
    body = json.loads(json.dumps(data))
    body[SLICE_KEY][SEAL_KEY] = ""
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def sealed(data: Mapping[str, Any]) -> dict[str, Any]:
    """A plain JSON copy of a slice file's content with its ``content_sha256`` seal set."""
    plain = json.loads(json.dumps(data, default=str))
    plain[SLICE_KEY][SEAL_KEY] = seal_digest(plain)
    return plain


def slice_file_name(dag_id: str, group_id: str) -> str:
    """File name of a group's slice; the DAG template computes the same name.

    Ids are cut and a hash of both is added, so the name stays unique and fits the 255-byte
    file name limit for the longest DAG id Airflow allows.
    """
    digest = hashlib.sha256(f"{dag_id}\n{group_id}".encode()).hexdigest()[:16]
    return f"{dag_id[:100]}.{group_id[:60]}.{digest}.json"


def _literal_assignments(tree: ast.Module) -> dict[str, ast.expr]:
    found: dict[str, ast.expr] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name) and target.id in (DAG_ID_CONSTANT, SLICES_CONSTANT):
                found[target.id] = value
    return found


def _names(value: Any, what: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ValueError(f"{what} must be a list of model names")
    bad = [v for v in value if not _MODEL_NAME_RE.match(v)]
    if bad:
        raise ValueError(f"{what} has names that are not plain dbt model names: {bad[:5]}")
    if len(set(value)) != len(value):
        raise ValueError(f"{what} lists a model more than once")
    return tuple(value)


def _parse_declared_groups(dag_id: Any, declared: Any, label: str) -> list[GroupSpec]:
    if not isinstance(dag_id, str) or not _NAME_RE.match(dag_id):
        raise ValueError(f"{DAG_ID_CONSTANT} must be a plain DAG id string")
    if not isinstance(declared, dict):
        raise ValueError(f"{SLICES_CONSTANT} must be a dict of groups")
    file_groups: list[GroupSpec] = []
    for group_id, spec in declared.items():
        if not isinstance(group_id, str) or not _NAME_RE.match(group_id):
            raise ValueError(f"group id {group_id!r} is not a plain name")
        if not isinstance(spec, dict) or set(spec) != {"models", "reads"}:
            raise ValueError(f"group {group_id} must declare exactly 'models' and 'reads'")
        models = _names(spec["models"], f"group {group_id} models")
        reads = _names(spec["reads"], f"group {group_id} reads")
        if not models:
            raise ValueError(f"group {group_id} declares no models")
        file_groups.append(GroupSpec(dag_id, group_id, models, reads, label))
    return file_groups


def _read_one_dag_file(path: Path, label: str) -> tuple[list[GroupSpec], Problem | None]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=label)
    except (OSError, SyntaxError, ValueError) as exc:
        return [], Problem(label, None, f"cannot read the DAG file: {exc}")
    consts = _literal_assignments(tree)
    if SLICES_CONSTANT not in consts:
        return [], None
    try:
        dag_id = ast.literal_eval(consts[DAG_ID_CONSTANT]) if DAG_ID_CONSTANT in consts else None
        declared = ast.literal_eval(consts[SLICES_CONSTANT])
        return _parse_declared_groups(dag_id, declared, label), None
    except (ValueError, TypeError, SyntaxError) as exc:
        return [], Problem(label, None, f"invalid {SLICES_CONSTANT}: {exc}")


def read_dag_declarations(
    dag_files: Sequence[tuple[Path, str]],
) -> tuple[list[GroupSpec], list[Problem]]:
    """Read ``DAG_ID`` and ``DBT_MANIFEST_SLICES`` from DAG files without running them.

    ``dag_files`` holds (path, label) pairs. A file without ``DBT_MANIFEST_SLICES`` is not a
    generated consumer DAG and is skipped; an empty dict is a DAG without dbt groups (for
    example a workflow whose sessions are all blocked). A DAG id that two files declare blocks
    both files.
    """
    groups: list[GroupSpec] = []
    problems: list[Problem] = []
    for path, label in dag_files:
        file_groups, problem = _read_one_dag_file(path, label)
        if problem is not None:
            problems.append(problem)
        else:
            groups.extend(file_groups)
    files_by_dag: dict[str, set[str]] = {}
    for g in groups:
        files_by_dag.setdefault(g.dag_id, set()).add(g.dag_file)
    clashes = {dag_id for dag_id, files in files_by_dag.items() if len(files) > 1}
    for dag_id in sorted(clashes):
        shown = ", ".join(sorted(files_by_dag[dag_id]))
        problems.extend(
            Problem(label, None, f"DAG id {dag_id} is declared by {shown}")
            for label in sorted(files_by_dag[dag_id])
        )
    return [g for g in groups if g.dag_id not in clashes], problems


def _is_ephemeral(node: Mapping[str, Any]) -> bool:
    return str((node.get("config") or {}).get("materialized") or "").lower() == "ephemeral"


def _rel_file(node: Mapping[str, Any], key: str) -> str | None:
    raw = node.get(key)
    if not raw:
        return None
    rel = str(raw).split("://", 1)[1] if "://" in str(raw) else str(raw)
    path = PurePosixPath(rel.replace("\\", "/"))
    if path.is_absolute() or ".." in path.parts:
        raise ValueError(f"{key} {raw!r} is not a plain path inside the dbt project")
    return path.as_posix()


class _Manifest:
    def __init__(
        self,
        manifest: Mapping[str, Any],
        project_dir: Path,
        manifest_mtime_ns: int | None = None,
    ) -> None:
        self.manifest_mtime_ns = manifest_mtime_ns
        self.metadata = dict(manifest.get("metadata") or {})
        self.project = str(self.metadata.get("project_name") or "")
        self.nodes: dict[str, dict[str, Any]] = dict(manifest.get("nodes") or {})
        self.sources: dict[str, dict[str, Any]] = dict(manifest.get("sources") or {})
        self.project_dir = project_dir
        self.by_name: dict[str, str] = {}
        self.tests_of: dict[str, list[str]] = {}
        for uid, node in self.nodes.items():
            rtype = node.get("resource_type")
            if rtype in (*_TASK_TYPES, "seed") and node.get("package_name") == self.project:
                self.by_name[str(node.get("name"))] = uid
            elif rtype == "test":
                for parent in (node.get("depends_on") or {}).get("nodes") or []:
                    self.tests_of.setdefault(parent, []).append(uid)
        self._file_hashes: dict[str, str | None] = {}
        self._stale: dict[str, str | None] = {}

    def parents(self, uid: str) -> list[str]:
        return list((self.nodes[uid].get("depends_on") or {}).get("nodes") or [])

    def name(self, uid: str) -> str:
        return str(self.nodes.get(uid, {}).get("name") or uid)

    def file_hash(self, rel: str) -> str | None:
        if rel not in self._file_hashes:
            try:
                data = (self.project_dir / rel).read_bytes()
            except OSError:
                self._file_hashes[rel] = None
            else:
                self._file_hashes[rel] = hashlib.sha256(data).hexdigest()
        return self._file_hashes[rel]

    def _compute_stale_reason(self, uid: str) -> str | None:
        node = self.nodes[uid]
        try:
            rel = _rel_file(node, "original_file_path")
            text = (self.project_dir / rel).read_text(encoding="utf-8") if rel else None
        except (OSError, ValueError) as exc:
            return f"cannot read the file of {self.name(uid)}: {exc}"
        if text is None:
            return f"{self.name(uid)} has no file in the manifest"
        code = str(node.get("raw_code") or "").strip()
        if node.get("resource_type") == "snapshot":
            # A snapshot's raw_code is the body of its {% snapshot %} block.
            if code not in text:
                return f"{rel} differs from the manifest"
            return None
        if text.strip() != code:
            return f"{rel} differs from the manifest"
        return None

    def stale(self, uid: str) -> str | None:
        if uid not in self._stale:
            self._stale[uid] = self._compute_stale_reason(uid)
        return self._stale[uid]

    def files_of(self, uids: Iterable[str]) -> dict[str, str | None]:
        files: dict[str, str | None] = {PROJECT_FILE: self.file_hash(PROJECT_FILE)}
        for uid in uids:
            node = self.nodes[uid]
            for key in ("original_file_path", "patch_path"):
                rel = _rel_file(node, key)
                if rel:
                    files[rel] = self.file_hash(rel)
        return files

    def newer_than_manifest(self, rels: Iterable[str]) -> list[str]:
        if self.manifest_mtime_ns is None:
            return []
        newer = []
        for rel in sorted(set(rels)):
            try:
                mtime = (self.project_dir / rel).stat().st_mtime_ns
            except OSError:
                continue
            if mtime > self.manifest_mtime_ns:
                newer.append(rel)
        return newer

    def view_version(self, uid: str) -> str:
        node = self.nodes[uid]
        parents = self.parents(uid)
        payload = {
            "raw_code": str(node.get("raw_code") or "").strip(),
            "config": node.get("config") or {},
            "relation_name": node.get("relation_name"),
            "database": node.get("database"),
            "schema": node.get("schema"),
            "alias": node.get("alias"),
            "depends_on": sorted(parents),
            "sources": {p: (self.sources.get(p) or {}).get("relation_name") for p in parents},
        }
        blob = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(blob).hexdigest()

    def hold_back_reason(self, uid: str) -> str | None:
        node = self.nodes[uid]
        name = self.name(uid)
        materialized = str((node.get("config") or {}).get("materialized") or "")
        if node.get("resource_type") != "model" or materialized != "view":
            kind = materialized or node.get("resource_type")
            return f"{name} is materialized as {kind}, not a view"
        others = [p for p in self.parents(uid) if not p.startswith("source.")]
        if others:
            shown = ", ".join(self.name(p) for p in others[:3])
            return f"{name} reads {shown}, not only sources"
        if self.tests_of.get(uid):
            return (
                f"{name} has data tests, which must run before each DAG that reads it; "
                "move them to the models that read it"
            )
        code = str(node.get("raw_code") or "")
        if _TODO_RE.search(code):
            return f"{name} still has a TODO placeholder"
        if _RUNTIME_VALUE_RE.search(code):
            return f"{name} uses var() or env_var(), so one build cannot serve every run"
        return self.stale(uid)


def _flatten(m: _Manifest, uid: str, keep: set[str], seen: set[str]) -> list[str]:
    out: list[str] = []
    for parent in m.parents(uid):
        node = m.nodes.get(parent)
        if node is not None and _is_ephemeral(node) and parent not in keep:
            if parent in seen:
                continue
            seen.add(parent)
            out.extend(_flatten(m, parent, keep, seen))
        else:
            out.append(parent)
    return list(dict.fromkeys(out))


def _newer_reason(m: _Manifest, rels: Iterable[str]) -> str | None:
    newer = m.newer_than_manifest(rels)
    if not newer:
        return None
    shown = ", ".join(newer[:5]) + (" ..." if len(newer) > 5 else "")
    return f"{shown} changed after the dbt manifest was written: run dbt parse again"


def _classify_shared_view(
    m: _Manifest,
    name: str,
    owners: Mapping[str, Sequence[GroupSpec]],
) -> tuple[str | None, str | None]:
    uid = m.by_name.get(name)
    if uid is None:
        return None, f"{name} is not a model in the dbt manifest"
    if name in owners:
        shown = ", ".join(sorted(g.key for g in owners[name]))
        return None, f"{name} is also a task in {shown}"
    reason = m.hold_back_reason(uid)
    if reason is not None:
        return None, reason
    try:
        view_files = m.files_of([uid])
    except ValueError as exc:
        return None, f"{name}: {exc}"
    unreadable = [rel for rel, h in view_files.items() if h is None]
    if unreadable:
        return None, f"{name}: cannot read {', '.join(unreadable)} in the dbt project"
    if (newer := _newer_reason(m, view_files)) is not None:
        return None, f"{name}: {newer}"
    return m.view_version(uid), None


def _build_group_slice_entry(
    m: _Manifest,
    g: GroupSpec,
    owners: Mapping[str, Sequence[GroupSpec]],
    readers: Mapping[str, Sequence[GroupSpec]],
    views: Mapping[str, str],
    held_back: Mapping[str, str],
) -> tuple[dict[str, Any], list[str]]:
    reasons = _group_problems(m, g, owners, readers, held_back)
    if reasons:
        return {}, reasons
    try:
        group_slice = _group_slice(m, g, views)
    except ValueError as exc:
        return {}, [str(exc)]
    files = group_slice[SLICE_KEY]["files"]
    missing = [rel for rel, digest in files.items() if not digest]
    if missing:
        return {}, [f"cannot read {rel} in the dbt project" for rel in missing]
    if (newer := _newer_reason(m, files)) is not None:
        return {}, [newer]
    return group_slice, []


def build_slices(
    manifest: Mapping[str, Any],
    project_dir: Path,
    groups: Sequence[GroupSpec],
    *,
    manifest_mtime_ns: int | None = None,
) -> SliceResult:
    """Return the slice of each group and ``shared_staging.json``, failing closed per group.

    With ``manifest_mtime_ns`` (the time ``dbt parse`` wrote the manifest), a group or view
    whose files changed after it is blocked or held back.
    """
    m = _Manifest(manifest, project_dir, manifest_mtime_ns)
    result = SliceResult(groups=len(groups))
    owners: dict[str, list[GroupSpec]] = {}
    readers: dict[str, list[GroupSpec]] = {}
    for g in groups:
        for name in g.models:
            owners.setdefault(name, []).append(g)
        for name in g.reads:
            readers.setdefault(name, []).append(g)

    views: dict[str, str] = {}
    held_back: dict[str, str] = {}
    for name in sorted(readers):
        version, reason = _classify_shared_view(m, name, owners)
        if version is not None:
            views[name] = version
        elif reason is not None:
            held_back[name] = reason

    for g in groups:
        group_slice, reasons = _build_group_slice_entry(m, g, owners, readers, views, held_back)
        if reasons:
            result.blocked_groups += 1
            result.problems.extend(Problem(g.dag_file, g.group_id, r) for r in reasons)
            group_slice = {
                SLICE_KEY: {"dag_id": g.dag_id, "group_id": g.group_id, "blocked": reasons}
            }
        result.files[slice_file_name(g.dag_id, g.group_id)] = group_slice

    staging_files = m.files_of(m.by_name[name] for name in views)
    result.files[SHARED_STAGING_FILE] = {
        "metadata": m.metadata,
        SLICE_KEY: {
            "views": dict(sorted(views.items())),
            "held_back": dict(sorted(held_back.items())),
            "files": dict(sorted(staging_files.items())),
        },
    }
    result.shared_views = len(views)
    result.held_back_views = len(held_back)
    return result


def _validate_group_declarations(
    m: _Manifest,
    g: GroupSpec,
    owners: Mapping[str, Sequence[GroupSpec]],
    held_back: Mapping[str, str],
) -> tuple[list[str], list[str]]:
    reasons: list[str] = []
    declared: list[str] = []
    for name in g.models:
        uid = m.by_name.get(name)
        if uid is None or m.nodes[uid].get("resource_type") not in _TASK_TYPES:
            reasons.append(f"model {name} is not a model or snapshot in the dbt manifest")
            continue
        if _is_ephemeral(m.nodes[uid]):
            reasons.append(f"model {name} is ephemeral; ephemeral models are not tasks")
            continue
        others = [o.key for o in owners[name] if o is not g]
        if others:
            reasons.append(f"model {name} is also a task in {', '.join(sorted(others))}")
        declared.append(uid)
    reasons.extend(
        f"shared staging view {held_back[name]}" for name in g.reads if name in held_back
    )
    return declared, reasons


def _parent_dependency_problem(
    m: _Manifest,
    uid: str,
    parent: str,
    g: GroupSpec,
    owners: Mapping[str, Sequence[GroupSpec]],
    readers: Mapping[str, Sequence[GroupSpec]],
) -> str | None:
    if parent not in m.nodes:
        return f"{m.name(uid)} depends on {parent}, which is not in the manifest"
    parent_name = m.name(parent)
    if parent_name in g.reads:
        return None
    if parent_name in readers:
        return (
            f"{m.name(uid)} reads the shared staging view {parent_name}, which the "
            "group does not declare in reads, so it would not wait for its build"
        )
    if parent_name not in owners:
        return (
            f"{m.name(uid)} needs {parent_name}, which no DAG builds (the DAG "
            "that would build it is blocked, or its mapping is not converted)"
        )
    return None


def _inspect_node_parents(
    m: _Manifest,
    uid: str,
    in_group: set[str],
    g: GroupSpec,
    owners: Mapping[str, Sequence[GroupSpec]],
    readers: Mapping[str, Sequence[GroupSpec]],
    walk: list[str],
) -> list[str]:
    problems: list[str] = []
    for parent in m.parents(uid):
        if parent.startswith("source.") or parent in in_group:
            continue
        node = m.nodes.get(parent)
        if node is not None and node.get("resource_type") == "seed":
            continue
        if node is not None and _is_ephemeral(node):
            walk.append(parent)
            continue
        if (issue := _parent_dependency_problem(m, uid, parent, g, owners, readers)) is not None:
            problems.append(issue)
    return problems


def _group_problems(
    m: _Manifest,
    g: GroupSpec,
    owners: Mapping[str, Sequence[GroupSpec]],
    readers: Mapping[str, Sequence[GroupSpec]],
    held_back: Mapping[str, str],
) -> list[str]:
    declared, reasons = _validate_group_declarations(m, g, owners, held_back)
    if reasons:
        return reasons
    in_group = set(declared)
    walk = list(declared)
    seen: set[str] = set()
    while walk:
        uid = walk.pop()
        if uid in seen:
            continue
        seen.add(uid)
        if (problem := m.stale(uid)) is not None:
            reasons.append(problem)
        reasons.extend(_inspect_node_parents(m, uid, in_group, g, owners, readers, walk))
    return sorted(set(reasons))


def _group_slice(m: _Manifest, g: GroupSpec, views: Mapping[str, str]) -> dict[str, Any]:
    declared = [m.by_name[name] for name in g.models]
    reachable: list[str] = []
    walk = list(declared)
    seen: set[str] = set()
    while walk:
        uid = walk.pop()
        if uid in seen:
            continue
        seen.add(uid)
        for parent in m.parents(uid):
            node = m.nodes.get(parent)
            if node is not None and _is_ephemeral(node):
                reachable.append(parent)
                walk.append(parent)
    reachable = list(dict.fromkeys(reachable))
    keep = {uid for uid in reachable if m.tests_of.get(uid)}
    members = [*declared, *sorted(keep)]
    nodes: dict[str, dict[str, Any]] = {}
    for uid in members:
        node = json.loads(json.dumps(m.nodes[uid]))
        node.setdefault("depends_on", {})["nodes"] = _flatten(m, uid, keep, set())
        nodes[uid] = node
    for uid in members:
        for test_uid in m.tests_of.get(uid, []):
            nodes.setdefault(test_uid, m.nodes[test_uid])
    tests = [t for t in nodes if t not in members]
    files = m.files_of([*members, *reachable, *tests, *(m.by_name[r] for r in g.reads)])
    return {
        "metadata": m.metadata,
        "nodes": nodes,
        "sources": {},
        "exposures": {},
        SLICE_KEY: {
            "dag_id": g.dag_id,
            "group_id": g.group_id,
            "models": sorted(g.models),
            "reads": {name: views[name] for name in sorted(g.reads)},
            "files": dict(sorted(files.items())),
        },
    }


def write_slices(files: Mapping[str, Mapping[str, Any]], slice_dir: Path) -> None:
    """Replace ``slice_dir`` with exactly ``files``, each sealed (``seal_digest``).

    No slice of an earlier run survives.
    """
    parent = slice_dir.parent
    parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=f".{slice_dir.name}.new-", dir=parent))
    old: Path | None = None
    try:
        tmp.chmod(0o755)  # Airflow workers read the copied folder as another user.
        for name, data in sorted(files.items()):
            (tmp / name).write_text(
                json.dumps(sealed(data), sort_keys=True, separators=(",", ":")),
                encoding="utf-8",
            )
        if slice_dir.exists():
            old = parent / f".{slice_dir.name}.old-{os.getpid()}"
            if old.exists():
                shutil.rmtree(old)
            os.replace(slice_dir, old)
        os.replace(tmp, slice_dir)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)
        if old is not None and old.exists():
            shutil.rmtree(old, ignore_errors=True)


def collect_dag_files(dbt_dir: Path, airflow_dags_dir: Path | None) -> list[tuple[Path, str]]:
    """Every ``*.py`` under ``<dbt_dir>/airflow/dags`` and ``airflow_dags_dir``, once each."""
    found: list[tuple[Path, str]] = []
    seen: set[Path] = set()
    roots = [(dbt_dir / "airflow" / "dags", dbt_dir)]
    if airflow_dags_dir is not None:
        roots.append((airflow_dags_dir, airflow_dags_dir))
    for scan_root, label_root in roots:
        if not scan_root.is_dir():
            continue
        for py_path in sorted(scan_root.rglob("*.py")):
            resolved = py_path.resolve()
            if py_path.is_file() and resolved not in seen:
                seen.add(resolved)
                found.append((py_path, py_path.relative_to(label_root).as_posix()))
    return found


def slice_project(
    dbt_dir: Path, airflow_dags_dir: Path | None, manifest_path: Path | None = None
) -> SliceResult:
    """Read the DAG declarations and the manifest of ``dbt_dir``; return the slices."""
    path = manifest_path or dbt_dir / "target" / "manifest.json"
    try:
        mtime_ns = path.stat().st_mtime_ns
    except OSError as exc:
        raise ValueError(f"cannot read the dbt manifest {path}: {exc}") from exc
    manifest = load_manifest(path)
    groups, problems = read_dag_declarations(collect_dag_files(dbt_dir, airflow_dags_dir))
    result = build_slices(manifest, dbt_dir, groups, manifest_mtime_ns=mtime_ns)
    result.problems[:0] = problems
    return result


def load_manifest(path: Path) -> dict[str, Any]:
    """Read a dbt ``manifest.json``; raise ``ValueError`` when it is not a manifest."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read the dbt manifest {path}: {exc}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("nodes"), dict):
        raise ValueError(f"{path} is not a dbt manifest (no nodes)")
    if not (data.get("metadata") or {}).get("project_name"):
        raise ValueError(f"{path} has no metadata.project_name")
    return data
