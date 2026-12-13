"""Manifest slices for unit tests that import generated DAGs with stub Airflow (#90).

A generated DAG loads its dbt manifest slices from ``<DBT_PROJECT_PATH>/target/dag_manifests``
at import and refuses to import without them. Unit tests that run a DAG file against stub
Airflow and Cosmos modules use ``with_test_slices`` to write valid slices for the groups the
DAG declares, and to point the DAG at that project folder. Keep the copies in step.
"""

from __future__ import annotations

import ast
import atexit
import hashlib
import json
import re
import shutil
import tempfile
from pathlib import Path

try:
    from odi2dbt.core import dag_manifests as dm
except ImportError:
    from inf2dbt.core import dag_manifests as dm

_ROOT = Path(tempfile.mkdtemp(prefix="dag-slice-stubs-"))
atexit.register(shutil.rmtree, _ROOT, ignore_errors=True)
_PROJECT_PATH_RE = re.compile(r"^DBT_PROJECT_PATH = Path\(.*\)$", re.MULTILINE)
_COUNTER = [0]


def _constants(content: str) -> dict[str, object]:
    found: dict[str, object] = {}
    for node in ast.parse(content).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in ("DAG_ID", "DBT_MANIFEST_SLICES"):
                    found[target.id] = ast.literal_eval(node.value)
    return found


def slice_file_name(dag_id: str, group_id: str) -> str:
    """The slice file name that core/dag_manifests.py and the DAG template compute."""
    digest = hashlib.sha256(f"{dag_id}\n{group_id}".encode()).hexdigest()[:16]
    return f"{dag_id[:100]}.{group_id[:60]}.{digest}.json"


def write_test_slices(content: str, project_dir: Path, *, version: str = "v1") -> None:
    """Write a slice for each group the DAG declares, and an empty shared_staging.json."""
    slice_dir = project_dir / "target" / "dag_manifests"
    slice_dir.mkdir(parents=True, exist_ok=True)
    consts = _constants(content)
    slices = consts.get("DBT_MANIFEST_SLICES") or {}
    assert isinstance(slices, dict)
    for group_id, spec in slices.items():
        meta = {
            "dag_id": consts["DAG_ID"],
            "group_id": group_id,
            "models": sorted(spec["models"]),
            "reads": dict.fromkeys(sorted(spec["reads"]), version),
            "files": {},
        }
        path = slice_dir / slice_file_name(str(consts["DAG_ID"]), group_id)
        path.write_text(json.dumps(dm.sealed({"nodes": {}, "dag_slice": meta})), encoding="utf-8")
    staging = slice_dir / "shared_staging.json"
    if not staging.exists():
        empty = {"dag_slice": {"views": {}, "held_back": {}, "files": {}}}
        staging.write_text(json.dumps(dm.sealed(empty)), encoding="utf-8")


def with_test_slices(content: str, project_dir: Path | None = None) -> str:
    """Return the DAG text pointed at a project folder that holds valid test slices."""
    if project_dir is None:
        _COUNTER[0] += 1
        project_dir = _ROOT / f"project_{_COUNTER[0]}"
    write_test_slices(content, project_dir)
    new_line = f"DBT_PROJECT_PATH = Path({str(project_dir)!r})"
    text, count = _PROJECT_PATH_RE.subn(lambda _m: new_line, content, count=1)
    assert count == 1, "the DAG has no DBT_PROJECT_PATH line"
    return text
