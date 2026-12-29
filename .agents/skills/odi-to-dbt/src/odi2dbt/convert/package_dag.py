"""Airflow DAG of an ODI package that runs several mappings.

Each mapping of such a package has its own proposal, dbt models and DAG (``cosmos_emitter``).
The package DAG built here only keeps the order: one task for each package step, wired by
``OkNextStep`` / ``KoNextStep`` like the steps of a single-mapping package.

* A mapping step starts the mapping's DAG and waits for it. The step fails when that DAG run
  fails, when the DAG does not exist, or when it is paused.
* A variable step is a task that fails until a person implements it.
* When a run id variable is configured, every mapping of one package run gets the same run id,
  as the steps of one ODI session do.

There is no fail-closed guard: ``convert`` writes this DAG only when every mapping of the
package has a DAG, and the DAG of a blocked mapping has its own guard.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from odi2dbt.convert.cosmos_emitter import (
    _DBT_VAR_NAME_RE,
    _flow_problems,
    _one_line,
    _step_problems,
    _UniqueNames,
    _wire_steps,
)
from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.core import escaping
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import PackageIR, package_step_key
from odi2dbt.propose.hierarchy_planner import package_dag_path, slugify


def package_dag_id(package: PackageIR) -> str:
    return f"odi_package_{slugify(package.package_name)}"


def package_dag_diagnostics(package: PackageIR) -> list[ConversionDiagnostic]:
    """ODI-DAG-001 for each reason why the package steps cannot be run in order."""
    return [
        ConversionDiagnostic.from_code(
            "ODI-DAG-001",
            source_artifact=package.artifact_id,
            component_name=package.package_name,
            message=f"{problem}. The package DAG is not written.",
        )
        for problem in _step_problems(package) + _flow_problems(package)
    ]


def _conf_template(run_id_var: str | None) -> str:
    """Jinja that Airflow renders to the JSON ``conf`` of each mapping DAG run."""
    if run_id_var is None:
        return "{{ (dag_run.conf or {}) | tojson }}"
    name = run_id_var.strip()
    if not _DBT_VAR_NAME_RE.match(name):
        raise ValueError(f"run_id_var must be a valid dbt var identifier, got {run_id_var!r}")
    # The Task SDK dag_run has no integer id, so the default is the start second of the run.
    return (
        "{% set conf = dag_run.conf or {} %}"
        f"{{% set run_id = conf.get('{name}') %}}"
        "{% set run_id = dag_run.run_after.timestamp() | int if run_id is none else run_id %}"
        f"{{{{ dict(conf, **{{'{name}': run_id}}) | tojson }}}}"
    )


def build_package_dag_file(
    package: PackageIR,
    mapping_dag_ids: Mapping[tuple[str, str], str],
    *,
    run_id_var: str | None = None,
) -> GeneratedFile:
    """Generate the DAG that starts the mapping DAGs of ``package`` in step order.

    ``mapping_dag_ids`` holds the DAG id of every mapping, by ``mapping_package_key``. Raises
    ``ValueError`` when the package has a problem that ``package_dag_diagnostics`` reports.
    """
    problems = _step_problems(package) + _flow_problems(package)
    if problems:
        raise ValueError(f"package '{package.package_name}': {'; '.join(problems)}")

    names = _UniqueNames(
        reserved_vars={"dag", "odi_package_status_watcher"},
        reserved_ids={"odi_package_status_watcher"},
    )
    tasks: list[dict[str, Any]] = []
    entry_vars: dict[str, list[str]] = {}
    exit_var: dict[str, str] = {}
    task_id_by_step: dict[str, str] = {}
    for idx, step in enumerate(package.steps, start=1):
        task_id = names.unique_id(f"step_{idx}_{slugify(step.name)}")
        var_name = names.unique_var(f"t_{task_id}")
        trigger_dag_id = (
            mapping_dag_ids[package_step_key(package, step)]
            if step.step_type == "MAPPING"
            else None
        )
        tasks.append(
            {
                "var_name": var_name,
                "task_id": task_id,
                "raw_name": _one_line(step.name),
                "trigger_dag_id": trigger_dag_id,
            }
        )
        entry_vars[step.step_id] = [var_name]
        exit_var[step.step_id] = var_name
        task_id_by_step[step.step_id] = task_id

    edges, gates = _wire_steps(package.steps, names, entry_vars, exit_var, task_id_by_step)
    edges = list(dict.fromkeys(edges))
    with_downstream = {src for src, _ in edges}
    nodes = [t["var_name"] for t in tasks] + [g["var_name"] for g in gates]
    rel_path = Path(package_dag_path(package))
    content = render_template(
        "package_dag.py.j2",
        folder_name=package.folder_name or "DEFAULT",
        package_name=package.package_name,
        source_sha256=package.source_sha256,
        dag_id=package_dag_id(package),
        mapping_dag_ids=sorted({t["trigger_dag_id"] for t in tasks if t["trigger_dag_id"]}),
        dag_doc_md=(
            f"ODI package `{package.package_name}` in folder `{package.folder_name or 'DEFAULT'}`. "
            "Starts the DAG of each mapping in the step order of the package, and waits for it.\n\n"
            "An external scheduler (for example BMC Control-M) starts each run through the Airflow "
            "API. Do not schedule the mapping DAGs on their own, and unpause them before the first "
            "run: a step fails when its DAG is paused."
        ),
        tasks=tasks,
        has_variable_steps=any(t["trigger_dag_id"] is None for t in tasks),
        conf_template=_conf_template(run_id_var),
        gates=gates,
        edges=edges,
        watcher_leaves=[n for n in nodes if n not in with_downstream] if gates else [],
        step_task_refs_literal=escaping.py_literal(
            {sid: {"tasks": [tid], "groups": []} for sid, tid in task_id_by_step.items()}
        ),
        unhandled_ko_steps_literal=escaping.py_literal(
            [s.step_id for s in package.steps if not s.ko_next_step]
        ),
    )
    ast.parse(content, filename=str(rel_path))
    return GeneratedFile(relative_path=rel_path, content=content, file_kind="cosmos_dag")
