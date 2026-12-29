"""Airflow DAG gate of `odi2dbt validate`.

Convert writes one Cosmos DAG per mapping or package, into `--dbt-dir` or into
`--airflow-dags-dir`. The gate checks every DAG it is given:

- The DAG must parse as Python (ODI-VAL-003).
- A DAG with the fail-closed guard task belongs to a mapping that convert blocked: it can
  never run, so it fails the gate (ODI-VAL-008) until the mapping converts cleanly.
- The DAG of a package with several mappings starts the DAGs that `MAPPING_DAG_IDS` lists; each
  one must be among the DAGs that the gate is given (ODI-VAL-011).
- A mapping whose models or snapshots still hold TODO(odi2dbt) placeholders must not have a
  runnable DAG: every DAG of that mapping must keep the fail-closed guard (ODI-VAL-008).

Models and DAGs are matched on the provenance header (`Source: folder=... | mapping=...`).
"""

from __future__ import annotations

import ast
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from odi2dbt.core import escaping
from odi2dbt.models.diagnostics import ConversionDiagnostic

FAIL_CLOSED_GUARD_TASK_ID = "odi_fail_closed_guard"
_SOURCE_RE = re.compile(
    r"^(?:--|#)\s*Source:\s*folder=(?P<folder>.*?)\s*\|\s*package=.*?\|\s*mapping=(?P<mapping>.+?)"
    r"\s*\|\s*SHA256:",
    re.MULTILINE,
)

MappingUnit = tuple[str, str]


@dataclass(frozen=True)
class DagFile:
    path: Path
    label: str
    unit: MappingUnit | None
    guard_message: str | None
    has_guard: bool
    dag_id: str | None = None
    mapping_dag_ids: tuple[str, ...] = ()


def _norm(value: str) -> str:
    return re.sub(r"[\s|]+", " ", escaping.unescape_jinja_text(value)).strip().lower()


def provenance_unit(content: str) -> MappingUnit | None:
    """(folder, mapping) from a generated model, snapshot or DAG header; None when shared."""
    match = _SOURCE_RE.search(content[:2000])
    if match is None:
        return None
    return _norm(match.group("folder")), _norm(match.group("mapping"))


def collect_dag_paths(dbt_dir: Path, airflow_dags_dir: Path | None) -> list[tuple[Path, str]]:
    """Every `*.py` DAG under `<dbt_dir>/airflow/dags` and under `airflow_dags_dir`, once each."""
    found: list[tuple[Path, str]] = []
    seen: set[Path] = set()
    roots: list[tuple[Path, Path]] = [(dbt_dir / "airflow" / "dags", dbt_dir)]
    if airflow_dags_dir is not None:
        roots.append((airflow_dags_dir, airflow_dags_dir))
    for scan_root, label_root in roots:
        if not scan_root.is_dir():
            continue
        for py_path in sorted(scan_root.rglob("*.py")):
            resolved = py_path.resolve()
            if not py_path.is_file() or resolved in seen:
                continue
            seen.add(resolved)
            found.append((py_path, py_path.relative_to(label_root).as_posix()))
    return found


def _guard_message(tree: ast.AST) -> tuple[bool, str | None]:
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        kwargs = {kw.arg: kw.value for kw in node.keywords if kw.arg}
        task_id = kwargs.get("task_id")
        if not (isinstance(task_id, ast.Constant) and task_id.value == FAIL_CLOSED_GUARD_TASK_ID):
            continue
        op_kwargs = kwargs.get("op_kwargs")
        if isinstance(op_kwargs, ast.Dict):
            for key, value in zip(op_kwargs.keys, op_kwargs.values, strict=True):
                if (
                    isinstance(key, ast.Constant)
                    and key.value == "message"
                    and isinstance(value, ast.Constant)
                    and isinstance(value.value, str)
                ):
                    return True, value.value
        return True, None
    return False, None


def _module_literal(tree: ast.Module, name: str) -> object:
    """Value of the module constant ``name``; None when it is absent or not a literal."""
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == name for t in node.targets
        ):
            try:
                return ast.literal_eval(node.value)
            except ValueError:
                return None
    return None


def _diag(code: str, path: Path, message: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        code, source_artifact=path.name, target_path=path, message=message
    )


def inspect_dags(
    dag_paths: Sequence[tuple[Path, str]],
) -> tuple[list[DagFile], list[ConversionDiagnostic]]:
    """Parse each DAG; return the parsed DAGs and an ODI-VAL-003 for each syntax error."""
    dags: list[DagFile] = []
    diags: list[ConversionDiagnostic] = []
    for path, label in dag_paths:
        text = path.read_text(encoding="utf-8")
        try:
            tree = ast.parse(text, filename=label)
        except SyntaxError as exc:
            diags.append(
                _diag(
                    "ODI-VAL-003",
                    path,
                    f"Python syntax error in Cosmos DAG '{label}' line {exc.lineno}: {exc.msg}",
                )
            )
            continue
        has_guard, message = _guard_message(tree)
        dag_id = _module_literal(tree, "DAG_ID")
        started = _module_literal(tree, "MAPPING_DAG_IDS")
        dags.append(
            DagFile(
                path,
                label,
                provenance_unit(text),
                message,
                has_guard,
                dag_id=dag_id if isinstance(dag_id, str) else None,
                mapping_dag_ids=tuple(str(d) for d in started) if isinstance(started, list) else (),
            )
        )
    return dags, diags


def check_package_dags(dags: Sequence[DagFile]) -> list[ConversionDiagnostic]:
    """ODI-VAL-011 for each package DAG that starts a DAG which is not among ``dags``."""
    known = {dag.dag_id for dag in dags}
    diags: list[ConversionDiagnostic] = []
    for dag in dags:
        missing = [dag_id for dag_id in dag.mapping_dag_ids if dag_id not in known]
        if missing:
            diags.append(
                _diag(
                    "ODI-VAL-011",
                    dag.path,
                    f"Package DAG '{dag.label}' starts DAGs that do not exist: "
                    f"{', '.join(missing)}. Convert every mapping of the package again.",
                )
            )
    return diags


def check_dag_guards(
    dags: Sequence[DagFile],
    blocked_units: Mapping[MappingUnit, Sequence[str]],
) -> list[ConversionDiagnostic]:
    """ODI-VAL-008 for each fail-closed DAG and each runnable DAG of a blocked mapping."""
    diags: list[ConversionDiagnostic] = []
    for dag in dags:
        if dag.has_guard:
            reason = re.sub(r"\s+", " ", dag.guard_message or "no guard message").strip()[:600]
            diags.append(
                _diag(
                    "ODI-VAL-008",
                    dag.path,
                    f"Airflow DAG '{dag.label}' is fail-closed: its mapping is blocked in "
                    f"conversion ({reason}). Resolve the blockers and run convert again; the DAG "
                    "cannot run until then.",
                )
            )
    by_unit: dict[MappingUnit, list[DagFile]] = {}
    for dag in dags:
        if dag.unit is not None:
            by_unit.setdefault(dag.unit, []).append(dag)
    for unit, files in sorted(blocked_units.items()):
        unit_dags = by_unit.get(unit, [])
        if not unit_dags or any(d.has_guard for d in unit_dags):
            continue
        shown = ", ".join(sorted(files)[:5])
        for dag in unit_dags:
            diags.append(
                _diag(
                    "ODI-VAL-008",
                    dag.path,
                    f"Airflow DAG '{dag.label}' has no fail-closed guard, but its mapping still has "
                    f"unresolved TODO(odi2dbt) placeholders ({shown}); the DAG would run blocked "
                    "models. Resolve the placeholders and run convert again.",
                )
            )
    return diags
