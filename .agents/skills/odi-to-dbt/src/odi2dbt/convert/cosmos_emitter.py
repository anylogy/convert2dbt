"""Corporate OSS Apache Airflow (astronomer-cosmos) DAG emitter for ODI 12c migrations.

Package step semantics carried into the generated DAG:

* When a ``PackageIR`` is present, every allowed step (the single ``MAPPING`` step plus
  ``VARIABLE`` auxiliary steps) is wired strictly in ``OkNextStep`` / ``KoNextStep`` order,
  preserving pre-steps, post-steps, and KO error branches.
* A single ``OkNextStep`` predecessor becomes a plain Airflow ``all_success`` dependency.
* ``KoNextStep`` branches and multi-incoming merges run through a gate task
  (``_evaluate_odi_step_gate``) that inspects upstream step outcomes and skips the target
  unless a matching OK/KO edge fired, paired with a final status watcher that fails the run
  if the fail-closed guard failed or any step without a KO handler failed.
* A package with several mapping steps has a DAG of its own (``package_dag.py``) that starts the
  DAG of each mapping; the mapping DAGs built here then have no package steps.
* Invalid package graphs (missing ``PackageIR`` when auxiliary steps exist, unsupported step
  types, missing/multiple mapping steps, unknown targets, cycles, or unreachable steps) emit
  ``ODI-DAG-001`` and fail closed via ``odi_fail_closed_guard``.
"""

from __future__ import annotations

import ast
import keyword
import re
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.core import escaping
from odi2dbt.core.naming import NameRegistry
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import MappingIR, PackageIR, PackageStepIR
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import slugify

_OK_CONVERSION_STATUSES = frozenset({"CONVERTED", "SKIPPED"})
_ALLOWED_PACKAGE_STEP_TYPES = frozenset({"MAPPING", "VARIABLE"})
_NON_PY_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]+")
_DBT_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_PATH_RE = re.compile(r"^[A-Za-z0-9_./-]+$")
_DBT_TARGET_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")

DEFAULT_DBT_PROJECT_PATH = "/opt/airflow/dbt/odi_migrated"
DEFAULT_DBT_EXECUTABLE_PATH = "/opt/airflow/venvs/dbt-core-v1/bin/dbt"
DEFAULT_PROFILES_YML_PATH = "/opt/airflow/dbt/profiles/profiles.yml"
DEFAULT_DBT_TARGET = "prod"

SHARED_STAGING_DAG_ID = "odi2dbt__shared_staging"
SHARED_STAGING_VARIABLE = "odi2dbt__shared_staging_versions"
SHARED_STAGING_DAG_FILE = "shared_staging_dag.py"
SHARED_STAGING_TIMEOUT_SECONDS = 3600


def check_deployment_path(label: str, value: str) -> str:
    """Return ``value`` when it is a plain absolute POSIX path, else raise ``ValueError``.

    Deployment paths go into Python and Jinja strings of the generated DAG, so only
    ``[A-Za-z0-9_./-]`` is allowed, and ``..`` segments are refused.
    """
    path = PurePosixPath(value)
    if not _SAFE_PATH_RE.match(value) or not path.is_absolute() or ".." in path.parts:
        raise ValueError(
            f"{label} must be a plain absolute POSIX path (characters A-Z a-z 0-9 _ . / - "
            f"only, no '..'): {value!r}"
        )
    return value


def check_profiles_yml_path(value: str) -> str:
    """Validate the profiles.yml path. Cosmos gives its folder to ``dbt --profiles-dir``."""
    check_deployment_path("profiles.yml path", value)
    if PurePosixPath(value).name != "profiles.yml":
        raise ValueError(
            "profiles.yml path must name a file called profiles.yml: Cosmos passes its folder "
            f"to dbt --profiles-dir, and dbt reads only <folder>/profiles.yml: {value!r}"
        )
    return value


def check_dbt_target(value: str) -> str:
    """Validate a dbt target name from profiles.yml."""
    if not _DBT_TARGET_RE.match(value):
        raise ValueError(f"dbt target must be a plain name ([A-Za-z0-9_-]): {value!r}")
    return value


def check_dag_deployment(
    *,
    dbt_project_path: str,
    dbt_executable_path: str,
    profiles_yml_path: str,
    target_name: str,
) -> None:
    """Fail closed on a deployment setting that would not import or would run the wrong dbt."""
    check_deployment_path("dbt project path", dbt_project_path)
    check_deployment_path("dbt executable path", dbt_executable_path)
    check_profiles_yml_path(profiles_yml_path)
    check_dbt_target(target_name)


def dag_subpath_from_relpath(rel_path: Path) -> Path:
    """Strip a leading ``airflow/dags/`` or ``dags/`` prefix while preserving subdirectories.

    ``convert --airflow-dags-dir`` writes DAGs straight into that folder, as inf2dbt does.
    """
    parts = rel_path.parts
    if len(parts) > 2 and parts[0] == "airflow" and parts[1] == "dags":
        return Path(*parts[2:])
    if len(parts) > 1 and parts[0] == "dags":
        return Path(*parts[1:])
    return rel_path


def numeric_run_id_airflow_expr(var_name: str) -> str:
    """Return an Airflow Jinja template resolving to an integer run id for ``var_name``.

    Precedence at Airflow task render time:
    1. Explicit numeric override supplied in ``dag_run.conf[var_name]`` (for example from
       Control-M, a sequence task, or dual-run reconciliation).
    2. Unix timestamp seconds of ``dag_run.run_after``, which Airflow 3 sets for every run and
       keeps on a retry. ``logical_date`` can be empty, and tasks do not get the integer
       ``dag_run.id``. Without a DAG run the template fails instead of using a made-up id.
    """
    cleaned = var_name.strip()
    if not cleaned or not _DBT_VAR_NAME_RE.match(cleaned):
        raise ValueError(
            "run_id_var must be a valid dbt var identifier "
            f"(matching [A-Za-z_][A-Za-z0-9_]*), got {var_name!r}"
        )
    return (
        "{{ "
        f"dag_run.conf.get('{cleaned}') "
        f"if dag_run.conf and dag_run.conf.get('{cleaned}') is not none "
        "else dag_run.run_after.timestamp() | int"
        " }}"
    )


def dbt_group_slice(proposal: HierarchyProposal) -> tuple[list[str], list[str]]:
    """Return (models, reads) of the mapping's Cosmos group, as its DAG declares them (#90).

    ``models`` are the models and snapshots the group runs: ephemeral models are not tasks.
    ``reads`` are the shared staging views the group needs: views over sources that the shared
    staging DAG builds once. A staging view over a source that an offload task of this DAG
    loads stays a task here, because its source table may not exist before the offload runs.
    """
    offload_sources = {t.source_component for t in proposal.offload_tasks}

    def is_shared(pm: Any) -> bool:
        sources = {pm.source_component, *pm.shared_source_components} - {None}
        return (
            pm.layer == "staging"
            and pm.materialization == "view"
            and not (sources & offload_sources)
        )

    by_name = {pm.model_name: pm for pm in proposal.models}
    shared = {pm.model_name for pm in proposal.models if is_shared(pm)}
    runnable = [
        pm.model_name
        for pm in proposal.models
        if pm.materialization != "ephemeral" and pm.model_name not in shared
    ]
    models = runnable + [snap.snapshot_name for snap in proposal.snapshots]
    if not models:
        return [pm.model_name for pm in proposal.models if pm.model_name in shared], []
    stack = [ref for name in runnable for ref in by_name[name].upstream_refs]
    stack += [snap.upstream_ref for snap in proposal.snapshots if snap.upstream_ref]
    reads: set[str] = set()
    seen: set[str] = set()
    while stack:
        name = stack.pop()
        if name in seen or name not in by_name:
            continue
        seen.add(name)
        if name in shared:
            reads.add(name)
        elif by_name[name].materialization == "ephemeral":
            stack.extend(by_name[name].upstream_refs)
    return models, sorted(reads)


def _py_ident(name: str, *, prefix: str = "t_") -> str:
    cleaned = _NON_PY_IDENT_RE.sub("_", name.strip()).strip("_").lower()
    if not cleaned:
        cleaned = "task"
    if cleaned[0].isdigit() or keyword.iskeyword(cleaned):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


class _UniqueNames:
    def __init__(self, reserved_vars: set[str], reserved_ids: set[str]) -> None:
        self._vars = set(reserved_vars)
        self._ids = set(reserved_ids)

    def unique_id(self, base: str) -> str:
        cand = _NON_PY_IDENT_RE.sub("_", base.strip()).strip("_").lower() or "task"
        if cand not in self._ids:
            self._ids.add(cand)
            return cand
        idx = 2
        while f"{cand}_{idx}" in self._ids:
            idx += 1
        final = f"{cand}_{idx}"
        self._ids.add(final)
        return final

    def unique_var(self, base: str) -> str:
        cand = _py_ident(base)
        if cand not in self._vars:
            self._vars.add(cand)
            return cand
        idx = 2
        while f"{cand}_{idx}" in self._vars:
            idx += 1
        final = f"{cand}_{idx}"
        self._vars.add(final)
        return final


@dataclass
class _OdiDagPlan:
    dag_kind: str
    selector_name: str
    dag_id: str
    dbt_group_id: str
    slice_models: list[str] = field(default_factory=list)
    slice_reads: list[str] = field(default_factory=list)
    offload_tasks: list[dict[str, Any]] = field(default_factory=list)
    aux_steps: list[dict[str, Any]] = field(default_factory=list)
    gates: list[dict[str, Any]] = field(default_factory=list)
    edges: list[tuple[str, str]] = field(default_factory=list)
    step_task_refs: dict[str, dict[str, Any]] = field(default_factory=dict)
    unhandled_ko_steps: list[str] = field(default_factory=list)
    dag_diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    guard_message: str | None = None
    has_watcher: bool = False
    watcher_leaves: list[str] = field(default_factory=list)


def _blocking_guard_message(
    mapping_name: str,
    conversion_status: str | None,
    diagnostics: Sequence[ConversionDiagnostic],
) -> str | None:
    """Return a fail-closed guard message when conversion failed or emitted any ERROR."""
    errors = [d for d in diagnostics if d.severity == ErrorSeverity.ERROR]
    status_blocked = conversion_status is not None and conversion_status not in _OK_CONVERSION_STATUSES
    if not status_blocked and not errors:
        return None
    clean_name = _one_line(mapping_name)
    summaries = list(dict.fromkeys(f"{d.code}: {_one_line(d.message)}" for d in errors))
    if summaries:
        shown = " | ".join(summaries[:5])
        if len(summaries) > 5:
            shown += f" (+{len(summaries) - 5} more)"
        if status_blocked:
            return f"odi2dbt: mapping {clean_name} is blocked (status={conversion_status}): {shown}"
        return f"odi2dbt: mapping {clean_name} has conversion errors: {shown}"
    return (
        f"odi2dbt: mapping {clean_name} is blocked (status={conversion_status}); "
        "resolve conversion errors before running dbt."
    )


def _validate_package_steps(
    package: PackageIR,
    mapping_ir: MappingIR,
) -> tuple[list[str], PackageStepIR | None]:
    """Validate the steps of a single-mapping package; return (problems, mapping step or None)."""
    problems = _step_problems(package)
    mapping_steps = [s for s in package.steps if s.step_type == "MAPPING"]
    mapping_step: PackageStepIR | None = None
    if len(mapping_steps) != 1:
        problems.append(
            f"package '{package.package_name}' has {len(mapping_steps)} MAPPING step(s); "
            "expected exactly 1"
        )
    else:
        mapping_step = mapping_steps[0]
        if mapping_step.mapping_name and mapping_step.mapping_name != mapping_ir.mapping_name:
            problems.append(
                f"package '{package.package_name}' MAPPING step '{mapping_step.name}' "
                f"targets '{mapping_step.mapping_name}', not '{mapping_ir.mapping_name}'"
            )
    return problems + _flow_problems(package), mapping_step


def _step_problems(package: PackageIR) -> list[str]:
    """Repeated step ids and step types that have no Airflow task."""
    problems: list[str] = []
    by_id: dict[str, PackageStepIR] = {}
    for step in package.steps:
        if step.step_id in by_id:
            problems.append(f"duplicate step_id {step.step_id!r} in package '{package.package_name}'")
        else:
            by_id[step.step_id] = step

    bad_types = [s for s in package.steps if s.step_type not in _ALLOWED_PACKAGE_STEP_TYPES]
    for s in bad_types:
        problems.append(
            f"step '{s.name}' has unsupported step_type '{s.step_type}' "
            "(only MAPPING and VARIABLE steps are supported)"
        )

    return problems


def _flow_problems(package: PackageIR) -> list[str]:
    """Unknown targets, loops and unreachable steps in the OkNextStep/KoNextStep flow."""
    problems: list[str] = []
    by_id: dict[str, PackageStepIR] = {}
    for step in package.steps:
        by_id.setdefault(step.step_id, step)
    adj: dict[str, list[str]] = {sid: [] for sid in by_id}
    targeted: set[str] = set()
    for step in package.steps:
        for fld, nxt in (("OkNextStep", step.ok_next_step), ("KoNextStep", step.ko_next_step)):
            if not nxt:
                continue
            if nxt not in by_id:
                problems.append(
                    f"step '{step.name}' {fld}={nxt!r} points to an unknown step_id"
                )
                continue
            adj[step.step_id].append(nxt)
            targeted.add(nxt)

    color = dict.fromkeys(by_id, 0)
    has_cycle = False
    for start in by_id:
        if color[start]:
            continue
        stack: list[tuple[str, int]] = [(start, 0)]
        color[start] = 1
        while stack:
            node, idx = stack[-1]
            if idx < len(adj[node]):
                stack[-1] = (node, idx + 1)
                nxt = adj[node][idx]
                if color[nxt] == 1:
                    has_cycle = True
                    problems.append(
                        f"cycle in package step flow at '{by_id[nxt].name}' "
                        f"(reached from '{by_id[node].name}')"
                    )
                elif color[nxt] == 0:
                    color[nxt] = 1
                    stack.append((nxt, 0))
            else:
                color[node] = 2
                stack.pop()

    if not has_cycle and by_id:
        roots = [s for s in package.steps if s.step_id not in targeted]
        if len(roots) != 1:
            root_names = ", ".join(s.name for s in roots) or "none"
            problems.append(
                f"package '{package.package_name}' has {len(roots)} entry step(s) ({root_names}); "
                "all steps must form one connected flow from a single entry step"
            )
        else:
            visited: set[str] = set()
            queue: deque[str] = deque([roots[0].step_id])
            while queue:
                cur = queue.popleft()
                if cur in visited:
                    continue
                visited.add(cur)
                for nxt in adj[cur]:
                    if nxt not in visited:
                        queue.append(nxt)
            unreachable = [s.name for s in package.steps if s.step_id not in visited]
            if unreachable:
                problems.append(
                    f"package '{package.package_name}' has unreachable step(s): "
                    f"{', '.join(unreachable)}"
                )

    return problems


def _wire_steps(
    steps: Sequence[PackageStepIR],
    names: _UniqueNames,
    entry_vars: dict[str, list[str]],
    exit_var: dict[str, str],
    task_id_by_step: dict[str, str],
) -> tuple[list[tuple[str, str]], list[dict[str, Any]]]:
    """Return the (edges, gates) that run ``steps`` in OkNextStep/KoNextStep order."""
    edges: list[tuple[str, str]] = []
    gates: list[dict[str, Any]] = []
    incoming: dict[str, list[tuple[str, str]]] = {s.step_id: [] for s in steps}
    for step in steps:
        if step.ok_next_step:
            incoming[step.ok_next_step].append((step.step_id, "OK"))
        if step.ko_next_step:
            incoming[step.ko_next_step].append((step.step_id, "KO"))

    for step in steps:
        inc = incoming[step.step_id]
        if not inc:
            continue
        if len(inc) == 1 and inc[0][1] == "OK":
            for ev in entry_vars[step.step_id]:
                edges.append((exit_var[inc[0][0]], ev))
            continue
        gate_id = names.unique_id(f"{task_id_by_step[step.step_id]}__step_gate")
        gate_var = names.unique_var(f"t_{gate_id}")
        gates.append(
            {
                "var_name": gate_var,
                "task_id": gate_id,
                # op_kwargs is an Airflow templated field: airflow_literal.
                "target_literal": escaping.airflow_literal(_one_line(step.name)),
                "incoming_literal": escaping.airflow_literal(
                    [{"step_id": sid, "branch": br} for sid, br in inc]
                ),
            }
        )
        for src_id in dict.fromkeys(sid for sid, _ in inc):
            edges.append((exit_var[src_id], gate_var))
        for ev in entry_vars[step.step_id]:
            edges.append((gate_var, ev))
    return edges, gates


def mapping_dag_id(proposal: HierarchyProposal) -> str:
    """Id of the DAG that runs the models of ``proposal``."""
    return f"odi_{_selector_name(proposal)}"


def _selector_name(proposal: HierarchyProposal) -> str:
    return proposal.selectors[0].name if proposal.selectors else slugify(proposal.mapping_name)


def _plan_odi_dag(
    mapping_ir: MappingIR,
    proposal: HierarchyProposal,
    *,
    package: PackageIR | None = None,
    conversion_status: str | None = None,
    diagnostics: Sequence[ConversionDiagnostic] = (),
) -> _OdiDagPlan:
    if package is not None and package.multi_mapping:
        package = None  # its steps are in the package DAG (package_dag.py), not in this one
    selector_name = _selector_name(proposal)
    dag_id = mapping_dag_id(proposal)
    dbt_group_id = f"dbt_{selector_name}"
    slice_models, slice_reads = dbt_group_slice(proposal)
    gate = "shared_staging_gate" if slice_reads else None

    names = _UniqueNames(
        reserved_vars={
            "dag", "dbt_group", "odi_fail_closed_guard", "odi_package_status_watcher",
            "shared_staging_gate",
        },
        reserved_ids={
            dbt_group_id, "odi_fail_closed_guard", "odi_package_status_watcher",
            "shared_staging_gate",
        },
    )

    offload_ctx: list[dict[str, Any]] = []
    for t in proposal.offload_tasks:
        tid = names.unique_id(slugify(t.task_name))
        var = names.unique_var(f"t_{tid}")
        offload_ctx.append(
            {
                "var_name": var,
                "task_id": tid,
                "engine": t.engine,
                "manifest_path": t.manifest_path,
            }
        )

    pre_dbt = [ot["var_name"] for ot in offload_ctx] + ([gate] if gate else [])

    aux_ctx: list[dict[str, Any]] = []
    gates: list[dict[str, Any]] = []
    edges: list[tuple[str, str]] = []
    step_task_refs: dict[str, dict[str, Any]] = {}
    unhandled_ko_steps: list[str] = []
    dag_diags: list[ConversionDiagnostic] = []
    has_watcher = False

    def _add_dag_error(message: str, component_name: str | None = None) -> None:
        dag_diags.append(
            ConversionDiagnostic.from_code(
                "ODI-DAG-001",
                source_artifact=mapping_ir.artifact_id,
                component_name=component_name or (package.package_name if package else proposal.package_name),
                message=message,
            )
        )

    if package is None:
        for pre in pre_dbt:
            edges.append((pre, "dbt_group"))
        if proposal.auxiliary_steps:
            for i, step_name in enumerate(proposal.auxiliary_steps, start=1):
                tid = names.unique_id(f"aux_{i}_{slugify(step_name)}")
                var = names.unique_var(f"t_{tid}")
                aux_ctx.append({"var_name": var, "task_id": tid, "raw_name": _one_line(step_name)})
                edges.append((var, "dbt_group"))
            _add_dag_error(
                f"Proposal lists {len(proposal.auxiliary_steps)} auxiliary package step(s) "
                f"({', '.join(proposal.auxiliary_steps)}) but PackageIR was not provided; "
                "OkNextStep/KoNextStep ordering, KO branches, and post-steps cannot be preserved."
            )
    elif not package.steps:
        for pre in pre_dbt:
            edges.append((pre, "dbt_group"))
        if proposal.auxiliary_steps:
            for i, step_name in enumerate(proposal.auxiliary_steps, start=1):
                tid = names.unique_id(f"aux_{i}_{slugify(step_name)}")
                var = names.unique_var(f"t_{tid}")
                aux_ctx.append({"var_name": var, "task_id": tid, "raw_name": _one_line(step_name)})
                edges.append((var, "dbt_group"))
            _add_dag_error(
                f"Package '{package.package_name}' has no steps in PackageIR while proposal "
                f"lists auxiliary step(s) ({', '.join(proposal.auxiliary_steps)})."
            )
    else:
        problems, mapping_step = _validate_package_steps(package, mapping_ir)
        if problems:
            for msg in problems:
                _add_dag_error(msg, component_name=package.package_name)
            for pre in pre_dbt:
                edges.append((pre, "dbt_group"))
            aux_idx = 0
            for step in package.steps:
                if step.step_type == "MAPPING":
                    continue
                aux_idx += 1
                tid = names.unique_id(f"aux_{aux_idx}_{slugify(step.name)}")
                var = names.unique_var(f"t_{tid}")
                aux_ctx.append({"var_name": var, "task_id": tid, "raw_name": _one_line(step.name)})
        else:
            assert mapping_step is not None
            entry_vars: dict[str, list[str]] = {}
            exit_var: dict[str, str] = {}
            task_id_by_step: dict[str, str] = {}
            aux_idx = 0

            for pre in pre_dbt:
                edges.append((pre, "dbt_group"))

            for step in package.steps:
                if step.step_type == "MAPPING":
                    entry_vars[step.step_id] = list(pre_dbt) if pre_dbt else ["dbt_group"]
                    exit_var[step.step_id] = "dbt_group"
                    task_id_by_step[step.step_id] = dbt_group_id
                    step_task_refs[step.step_id] = {
                        "tasks": [ot["task_id"] for ot in offload_ctx] + ([gate] if gate else []),
                        "groups": [dbt_group_id],
                    }
                else:
                    aux_idx += 1
                    tid = names.unique_id(f"aux_{aux_idx}_{slugify(step.name)}")
                    var = names.unique_var(f"t_{tid}")
                    aux_ctx.append(
                        {
                            "var_name": var,
                            "task_id": tid,
                            "raw_name": _one_line(step.name),
                            "step_id": step.step_id,
                        }
                    )
                    entry_vars[step.step_id] = [var]
                    exit_var[step.step_id] = var
                    task_id_by_step[step.step_id] = tid
                    step_task_refs[step.step_id] = {"tasks": [tid], "groups": []}

            step_edges, gates = _wire_steps(
                package.steps, names, entry_vars, exit_var, task_id_by_step
            )
            edges += step_edges

            if gates:
                has_watcher = True
                unhandled_ko_steps = [s.step_id for s in package.steps if not s.ko_next_step]

    if proposal.trigger.model == "airflow_schedule":
        dag_diags.append(
            ConversionDiagnostic.from_code(
                "ODI-DAG-002",
                source_artifact=mapping_ir.artifact_id,
                component_name=package.package_name if package else proposal.package_name,
                message=(
                    f"Proposal '{proposal.proposal_id}' sets trigger model airflow_schedule, but "
                    f"{proposal.trigger.airflow_schedule_problem or 'there is no legacy schedule'}; "
                    "choose external_scheduler and start runs from the enterprise scheduler."
                ),
            )
        )

    all_diags = [*mapping_ir.ingest_diagnostics, *diagnostics, *dag_diags]
    guard_message = _blocking_guard_message(mapping_ir.mapping_name, conversion_status, all_diags)
    effective_dag_kind = (
        "DbtTaskGroup"
        if (guard_message is not None or offload_ctx or aux_ctx or gates or gate)
        else proposal.cosmos_dag_kind
    )

    edges = list(dict.fromkeys(edges))
    watcher_leaves: list[str] = []
    if effective_dag_kind == "DbtTaskGroup":
        all_nodes = (
            [t["var_name"] for t in offload_ctx]
            + ([gate] if gate else [])
            + [a["var_name"] for a in aux_ctx]
            + ["dbt_group"]
            + [g["var_name"] for g in gates]
        )
        if guard_message is not None:
            has_upstream = {dst for _, dst in edges}
            roots = [n for n in all_nodes if n not in has_upstream]
            edges = [("odi_fail_closed_guard", r) for r in roots] + edges
        if has_watcher:
            has_downstream = {src for src, _ in edges}
            candidates = (
                (["odi_fail_closed_guard"] if guard_message is not None else []) + all_nodes
            )
            watcher_leaves = [n for n in candidates if n not in has_downstream]

    return _OdiDagPlan(
        dag_kind=effective_dag_kind,
        selector_name=selector_name,
        dag_id=dag_id,
        dbt_group_id=dbt_group_id,
        slice_models=slice_models,
        slice_reads=slice_reads,
        offload_tasks=offload_ctx,
        aux_steps=aux_ctx,
        gates=gates,
        edges=edges,
        step_task_refs=step_task_refs,
        unhandled_ko_steps=unhandled_ko_steps,
        dag_diagnostics=dag_diags,
        guard_message=guard_message,
        has_watcher=has_watcher,
        watcher_leaves=watcher_leaves,
    )


def cosmos_dag_diagnostics(
    mapping_ir: MappingIR,
    proposal: HierarchyProposal,
    *,
    package: PackageIR | None = None,
    conversion_status: str | None = None,
    diagnostics: Sequence[ConversionDiagnostic] = (),
) -> list[ConversionDiagnostic]:
    """Return DAG-level diagnostics (ODI-DAG-001) for the generated ODI Cosmos DAG."""
    plan = _plan_odi_dag(
        mapping_ir,
        proposal,
        package=package,
        conversion_status=conversion_status,
        diagnostics=diagnostics,
    )
    return list(plan.dag_diagnostics)


def build_cosmos_dag_file(
    mapping_ir: MappingIR,
    proposal: HierarchyProposal,
    *,
    package: PackageIR | None = None,
    dbt_project_path: str = DEFAULT_DBT_PROJECT_PATH,
    dbt_executable_path: str = DEFAULT_DBT_EXECUTABLE_PATH,
    profiles_yml_path: str = DEFAULT_PROFILES_YML_PATH,
    profile_name: str = "corporate_dwh",
    target_name: str = DEFAULT_DBT_TARGET,
    dbt_vars: dict[str, str] | None = None,
    run_id_var: str | None = None,
    conversion_status: str | None = None,
    diagnostics: Sequence[ConversionDiagnostic] = (),
    name_registry: NameRegistry | None = None,
) -> GeneratedFile:
    """Generate an air-gapped Airflow astronomer-cosmos DbtDag or DbtTaskGroup Python file.

    When ``package`` is supplied, ``OkNextStep`` / ``KoNextStep`` ordering, KO error
    branches, and post-steps are preserved in the emitted DAG. When ``conversion_status``
    is PARTIAL/FAILED or any ERROR diagnostic (including ``ODI-DAG-001``) is present, the
    emitted DAG switches to ``DbtTaskGroup`` with an upstream failing guard task so dbt
    never runs on incomplete or misordered tasks. When ``name_registry`` is provided,
    ``proposal.cosmos_dag_path`` is registered under ``mapping_ir.artifact_id`` so DAG
    path collisions fail closed with ``NameCollisionError``.
    """
    check_dag_deployment(
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        target_name=target_name,
    )
    dag_rel_path = Path(proposal.cosmos_dag_path)
    if name_registry is not None:
        name_registry.register(dag_rel_path.as_posix(), mapping_ir.artifact_id)

    merged_dbt_vars: dict[str, str] = dict(dbt_vars or {})
    if run_id_var is not None:
        cleaned = run_id_var.strip()
        if not cleaned or not _DBT_VAR_NAME_RE.match(cleaned):
            raise ValueError(
                "run_id_var must be a valid dbt var identifier "
                f"(matching [A-Za-z_][A-Za-z0-9_]*), got {run_id_var!r}"
            )
        if not any(k.lower() == cleaned.lower() for k in merged_dbt_vars):
            merged_dbt_vars[cleaned] = numeric_run_id_airflow_expr(cleaned)
    merged_dbt_vars = dict(sorted(merged_dbt_vars.items()))

    plan = _plan_odi_dag(
        mapping_ir,
        proposal,
        package=package,
        conversion_status=conversion_status,
        diagnostics=diagnostics,
    )

    content = render_template(
        "cosmos_dag.py.j2",
        folder_name=proposal.folder_name,
        package_name=proposal.package_name or None,
        mapping_name=mapping_ir.mapping_name,
        source_sha256=mapping_ir.source_sha256,
        dag_kind=plan.dag_kind,
        dag_id=plan.dag_id,
        dbt_group_id=plan.dbt_group_id,
        selector_name=plan.selector_name,
        tool="odi2dbt",
        manifest_slices={
            plan.dbt_group_id: {"models": plan.slice_models, "reads": plan.slice_reads}
        },
        has_shared_reads=bool(plan.slice_reads),
        shared_staging_dag_id=SHARED_STAGING_DAG_ID,
        shared_staging_variable=SHARED_STAGING_VARIABLE,
        shared_staging_timeout_seconds=SHARED_STAGING_TIMEOUT_SECONDS,
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        profile_name=profile_name,
        target_name=target_name,
        dbt_vars=merged_dbt_vars,
        offload_tasks=plan.offload_tasks,
        auxiliary_steps=plan.aux_steps,
        gates=plan.gates,
        edges=plan.edges,
        has_gates=bool(plan.gates),
        has_watcher=plan.has_watcher,
        watcher_leaves=plan.watcher_leaves,
        step_task_refs_literal=escaping.py_literal(plan.step_task_refs),
        unhandled_ko_steps_literal=escaping.py_literal(plan.unhandled_ko_steps),
        guard_task_id_literal=escaping.py_literal(
            "odi_fail_closed_guard" if plan.guard_message else None
        ),
        guard_message=plan.guard_message,
        # op_kwargs is an Airflow templated field: Airflow renders its strings as Jinja.
        guard_message_literal=(
            escaping.airflow_literal(plan.guard_message) if plan.guard_message is not None else None
        ),
        trigger_model=proposal.trigger.model,
        max_active_runs=proposal.trigger.max_active_runs,
        legacy_schedule=proposal.trigger.legacy_schedule,
        dag_doc_md=_dag_doc_md(proposal, mapping_ir),
    )
    ast.parse(content, filename=str(dag_rel_path))
    return GeneratedFile(
        relative_path=dag_rel_path,
        content=content,
        file_kind="cosmos_dag",
    )


def build_shared_staging_dag_file(
    relative_path: Path,
    *,
    dbt_project_path: str = DEFAULT_DBT_PROJECT_PATH,
    dbt_executable_path: str = DEFAULT_DBT_EXECUTABLE_PATH,
    profiles_yml_path: str = DEFAULT_PROFILES_YML_PATH,
    profile_name: str = "corporate_dwh",
    target_name: str = DEFAULT_DBT_TARGET,
) -> GeneratedFile:
    """Generate the DAG that builds every shared staging view once per deployment (#90).

    It has no ``Source:`` header: it belongs to no mapping. The views and their versions come
    from ``target/dag_manifests/shared_staging.json``, which `odi2dbt dag-manifests` writes.
    """
    check_dag_deployment(
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        target_name=target_name,
    )
    body = render_template(
        "shared_staging_dag.py.j2",
        tool="odi2dbt",
        shared_staging_dag_id=SHARED_STAGING_DAG_ID,
        shared_staging_variable=SHARED_STAGING_VARIABLE,
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        profile_name=profile_name,
        target_name=target_name,
        doc_md=(
            "Builds the shared staging views of the migrated ODI mappings once per deployment. "
            "Trigger it after each deployment of the dbt project, `target/dag_manifests` and the "
            "DAGs; the DAGs that read a view wait in `shared_staging_gate` until it is built."
        ),
        tags=["odi2dbt", "odi-12c", "dbt-core-v1", "shared-staging"],
    )
    content = (
        "# Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        "# Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n" + body
    )
    ast.parse(content, filename=str(relative_path))
    return GeneratedFile(relative_path=relative_path, content=content, file_kind="cosmos_dag")


def _dag_doc_md(proposal: HierarchyProposal, mapping_ir: MappingIR) -> str:
    trig = proposal.trigger
    starter = (
        "An external scheduler (for example BMC Control-M) starts each run through the Airflow API; "
        "the DAG has no schedule of its own."
    )
    if proposal.package_dag_path:
        unit = f"mapping `{mapping_ir.mapping_name}` of package `{proposal.package_name}`"
        starter = (
            f"The package DAG `{PurePosixPath(proposal.package_dag_path).stem}` starts each run, in "
            "the step order of the package; do not schedule this DAG on its own."
        )
    elif proposal.package_name:
        unit = f"package `{proposal.package_name}`"
    else:
        unit = f"mapping `{mapping_ir.mapping_name}`"
    return (
        f"ODI {unit} in folder `{proposal.folder_name}`.\n\n"
        f"Trigger model (approved in the proposal): `{trig.model}`. {starter}\n\n"
        f"Legacy schedule: {trig.legacy_schedule}.\n\n"
        f"max_active_runs: {trig.max_active_runs}."
    )


def _one_line(value: str) -> str:
    """Export text for a one-line message: line breaks and control characters removed."""
    return escaping.one_line(value)
