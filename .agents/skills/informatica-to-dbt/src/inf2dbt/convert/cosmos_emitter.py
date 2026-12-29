"""Corporate OSS Apache Airflow + astronomer-cosmos air-gapped DAG emitter.

Workflow semantics carried into the generated DAG:

* Each Informatica Session becomes its own Cosmos ``DbtTaskGroup`` whose ``select`` is scoped
  to that session's models, chained in WORKFLOWLINK order.
  Models that several sessions need (deduplicated staging views) run once in a shared group
  before the sessions that need them.
* Each OFFLOAD_ETL session runs only its own Apache Hop pipeline file, addressed by an absolute
  path under a configurable Hop project directory (Airflow Variable with a DAG-level default).
* WORKFLOWLINK conditions are executed, not commented:
  a plain ``$<from>.Status = SUCCEEDED`` link maps to the default ``all_success`` dependency,
  other status conditions run through a gate task that evaluates them on upstream task states,
  and conditions that cannot be evaluated faithfully make the DAG fail closed.
* ``FAIL_PARENT_IF_INSTANCE_FAILS`` is enforced by a final watcher task, the only DAG leaf,
  which fails the DAG run when a non-exempt instance failed.
* A Command task never runs its legacy OS commands: it fails closed (``INF-DAG-007``) until a
  reviewer supplies a replacement command in ``overrides.yml`` ``command_overrides``, which the
  DAG runs verbatim with Jinja rendering disabled.
"""

from __future__ import annotations

import ast
import keyword
import re
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path, PurePosixPath
from typing import Any

from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    render_template,
    with_provenance_lines,
)
from inf2dbt.convert.egress_guard import sanitize_diagnostic_text
from inf2dbt.core.escaping import airflow_literal, jinja_str, jinja_text, py_literal, py_str
from inf2dbt.core.naming import stable_stem
from inf2dbt.models.diagnostics import ConversionDiagnostic, EmittedFile
from inf2dbt.models.ir import WorkflowIR, WorkflowTaskIR
from inf2dbt.models.proposal import HierarchyProposal

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_NON_PY_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]+")
_NON_DAG_ID_RE = re.compile(r"[^a-z0-9_]+")


SHARED_STAGING_DAG_ID = "inf2dbt__shared_staging"
SHARED_STAGING_VARIABLE = "inf2dbt__shared_staging_versions"
SHARED_STAGING_DAG_FILE = "shared_staging_dag.py"
SHARED_STAGING_TIMEOUT_SECONDS = 3600
SHARED_STAGING_GATE = "shared_staging_gate"


def _slugify(name: str) -> str:
    return _NON_ALNUM_RE.sub("_", name.strip().lower()).strip("_") or "unnamed"


def shared_staging_models(proposal: HierarchyProposal) -> set[str]:
    """Staging views over sources that the shared staging DAG builds once (#90).

    A staging view over a table that an offload (Apache Hop) session of this workflow loads
    stays a task of the workflow DAG: the view must be built after the load.
    """
    offload_targets = {
        t.strip().lower() for spec in proposal.offload_specs for t in spec.target_tables
    }
    return {
        pm.model_name
        for pm in proposal.models
        if pm.layer == "staging"
        and pm.materialization == "view"
        and (pm.source_table or "").strip().lower() not in offload_targets
    }


def group_reads(
    proposal: HierarchyProposal, models: Collection[str], shared: Collection[str]
) -> list[str]:
    """Shared staging views that ``models`` read, directly or through ephemeral models."""
    by_name = {pm.model_name: pm for pm in proposal.models}
    stack = [ref for name in models if name in by_name for ref in by_name[name].upstream_refs]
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
    return sorted(reads)


def runnable_models(proposal: HierarchyProposal) -> list[str]:
    """Models that are tasks of the workflow DAG: not ephemeral, macros or shared staging."""
    shared = shared_staging_models(proposal)
    return [
        pm.model_name
        for pm in proposal.models
        if pm.materialization != "ephemeral"
        and pm.layer != "macros"
        and pm.model_name not in shared
    ]


def is_command_task(task: WorkflowTaskIR) -> bool:
    """Return True for a PowerCenter Command task instance."""
    return task.task_type.strip().lower() == "command"


def command_override_key(folder_name: str, workflow_name: str, instance_name: str) -> str:
    """Return the ``overrides.yml`` ``command_overrides`` key for a Command task instance."""
    return f"{folder_name}/{workflow_name}/{instance_name}"


def legacy_task_commands(task: WorkflowTaskIR) -> list[tuple[str, str]]:
    """Return the (name, command) VALUEPAIRs of a Command task in export order."""
    return [
        (key[len(COMMAND_ATTR_PREFIX) :], value)
        for key, value in task.attributes.items()
        if key.startswith(COMMAND_ATTR_PREFIX)
    ]


def scrub_command_text(text: str) -> str:
    """Remove passwords, tokens, DSN credentials and PII shapes from legacy command text.

    shortcut: pattern-based scrubbing misses secrets with no recognizable flag or key=value
    shape; upgrade to a site-specific secret scanner if the exports carry such commands.
    """
    out = _CLI_SECRET_FLAG_RE.sub(r"\1<redacted>", text)
    out = _PM_SECRET_FLAG_RE.sub(r"\1<redacted>", out)
    return sanitize_diagnostic_text(out)

HOP_PROJECT_DIR_VARIABLE = "inf2dbt_hop_project_dir"
HOP_RUN_SCRIPT_VARIABLE = "inf2dbt_hop_run_script"
HOP_RUN_CONFIG_VARIABLE = "inf2dbt_hop_run_config"
HOP_PIPELINE_SUBDIR = "pipelines"

FAIL_PARENT_ATTR = "FAIL_PARENT_IF_INSTANCE_FAILS"
FAIL_PARENT_DID_NOT_RUN_ATTR = "FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN"
TREAT_INPUTLINK_AS_AND_ATTR = "TREAT_INPUTLINK_AS_AND"

_STATUS_ATOM_RE = re.compile(
    r"^\$(?P<inst>[A-Za-z0-9_]+)\.status\s*(?P<op>=|<>|!=)\s*(?P<status>[A-Za-z_]+)$",
    re.IGNORECASE,
)
_OR_RE = re.compile(r"(?<=\s)OR(?=\s)", re.IGNORECASE)
_AND_RE = re.compile(r"(?<=\s)AND(?=\s)", re.IGNORECASE)
_SUPPORTED_STATUSES = frozenset({"SUCCEEDED", "FAILED"})
_SAFE_PATH_RE = re.compile(r"^[A-Za-z0-9_./-]+$")
_PLAIN_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_DBT_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TIME_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")
_DBT_TARGET_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")

DEFAULT_DBT_PROJECT_PATH = "/opt/airflow/dbt/enterprise_dwh"
DEFAULT_DBT_EXECUTABLE_PATH = "/opt/airflow/venvs/dbt-core-v1/bin/dbt"
DEFAULT_PROFILES_YML_PATH = "/opt/airflow/dbt/profiles/profiles.yml"
DEFAULT_DBT_TARGET = "prod"


def check_deployment_path(label: str, value: str) -> str:
    """Return ``value`` when it is a plain absolute POSIX path, else raise ``ValueError``.

    Deployment paths go into Python, shell and Jinja strings of the generated DAG, so only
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
_MDY_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})$")
_WEEKDAY_CRON: tuple[tuple[str, int], ...] = (
    ("sunday", 0),
    ("monday", 1),
    ("tuesday", 2),
    ("wednesday", 3),
    ("thursday", 4),
    ("friday", 5),
    ("saturday", 6),
)
_TRUTHY_VALUES = frozenset({"YES", "Y", "TRUE", "1"})
DAG_START_DATE = date(2026, 1, 1)
COMMAND_ATTR_PREFIX = "command:"
_CLI_SECRET_FLAG_RE = re.compile(
    r"((?<![\w-])--?(?:password|passwd|pwd|secret|token|api[_-]?key)(?:\s+|=))"
    r"(?:'[^'\n]*'|\"[^\"\n]*\"|[^\s'\"]+)",
    re.IGNORECASE,
)
_PM_SECRET_FLAG_RE = re.compile(
    r"(\bpm(?:cmd|rep)\b[^\n]*?\s-[px]\s+)(?:'[^'\n]*'|\"[^\"\n]*\"|[^\s'\"]+)",
    re.IGNORECASE,
)


def dag_subpath_from_relpath(rel_path: Path) -> Path:
    """Strip a leading ``airflow/dags/`` or ``dags/`` prefix while preserving subdirectories.

    Never flattens nested folders via ``Path.name`` so folder-scoped DAG paths remain distinct
    when written into ``--airflow-dags-dir``.
    """
    parts = rel_path.parts
    if len(parts) > 2 and parts[0] == "airflow" and parts[1] == "dags":
        return Path(*parts[2:])
    if len(parts) > 1 and parts[0] == "dags":
        return Path(*parts[1:])
    return rel_path


def resolve_cosmos_dag_path(
    proposal: HierarchyProposal,
    *,
    disambiguate: bool = False,
) -> Path:
    """Return the relative path for a proposal's Cosmos DAG file.

    Preserves ``proposal.cosmos_dag_path`` (including ``stable_stem`` hashes and folder
    subdirectories) whenever present. When ``proposal.cosmos_dag_path`` is ``None`` and
    ``disambiguate=True``, derives a collision-safe ``stable_stem(folder_name, workflow_name)``
    filename.
    """
    if proposal.cosmos_dag_path is not None:
        return proposal.cosmos_dag_path
    if disambiguate:
        stem = (
            stable_stem(proposal.folder_name, proposal.workflow_name)
            if proposal.folder_name
            else stable_stem(proposal.workflow_name)
        )
        return Path("airflow") / "dags" / f"dag_{stem}.py"
    return Path("airflow") / "dags" / f"dag_{_slugify(proposal.workflow_name)}.py"


def _dag_id_part(raw: str) -> str:
    return _NON_DAG_ID_RE.sub("_", raw.strip().lower()).strip("_") or "unnamed"


def resolve_cosmos_dag_id(
    proposal: HierarchyProposal,
    dag_rel_path: Path | None = None,
) -> str:
    """Derive a collision-safe Airflow ``dag_id`` matching ``dag_rel_path``.

    Preserves both ``stable_stem`` suffixes (for example ``dag_foldera__wf_daily__a1b2c3d4.py``)
    and folder subdirectories (for example ``airflow/dags/folder_a/dag_wf_daily.py``), while
    keeping plain unique slugs clean (for example ``dag_wf_daily.py`` -> ``wf_daily``).
    """
    rel = dag_rel_path if dag_rel_path is not None else resolve_cosmos_dag_path(proposal)
    sub = dag_subpath_from_relpath(rel)
    raw_stem = sub.stem
    stem_slug = raw_stem[4:] if raw_stem.startswith("dag_") and len(raw_stem) > 4 else raw_stem
    if sub.parent != Path("."):
        parent_parts = [_dag_id_part(p) for p in sub.parent.parts if p and p != "."]
        if parent_parts:
            return f"{'__'.join(parent_parts)}__{_dag_id_part(stem_slug)}"
    return _dag_id_part(stem_slug)


def hop_pipeline_name(mapping_name: str) -> str:
    """Return the Apache Hop pipeline name for an OFFLOAD_ETL mapping."""
    return f"hop_{_slugify(mapping_name)}"


def hop_pipeline_relpath(mapping_name: str) -> str:
    """Return the pipeline file path relative to the Hop project directory."""
    return f"{HOP_PIPELINE_SUBDIR}/{hop_pipeline_name(mapping_name)}.hpl"


def parse_link_condition(condition: str | None) -> list[list[dict[str, Any]]] | None:
    """Parse a WORKFLOWLINK condition into disjunctive normal form over task status atoms.

    Returns ``[]`` for an unconditional link, a list of AND-clauses joined by OR for a
    supported status condition, or ``None`` when the condition cannot be evaluated faithfully
    in Airflow (row counts, variables, parentheses, NOT, unsupported statuses, nested worklets).
    """
    text = " ".join((condition or "").split())
    if not text:
        return []
    if "(" in text or ")" in text:
        return None
    dnf: list[list[dict[str, Any]]] = []
    for disjunct in _OR_RE.split(text):
        clause: list[dict[str, Any]] = []
        for atom in _AND_RE.split(disjunct):
            m = _STATUS_ATOM_RE.match(atom.strip())
            if m is None:
                return None
            status = m.group("status").upper()
            if status not in _SUPPORTED_STATUSES:
                return None
            clause.append(
                {"instance": m.group("inst"), "negate": m.group("op") != "=", "status": status}
            )
        dnf.append(clause)
    return dnf


def _py_ident(name: str, *, prefix: str = "t_") -> str:
    cleaned = _NON_PY_IDENT_RE.sub("_", name.strip()).strip("_").lower()
    if not cleaned:
        cleaned = "task"
    if cleaned[0].isdigit() or keyword.iskeyword(cleaned):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


def _is_truthy(raw: str | None) -> bool:
    return raw is not None and raw.strip().upper() in _TRUTHY_VALUES


def _attr_ci(task: WorkflowTaskIR, *names: str) -> str | None:
    lowered = {k.strip().lower(): v for k, v in task.attributes.items()}
    for name in names:
        val = lowered.get(name.strip().lower())
        if val is not None:
            return val
    return None


def _parse_start_time(raw: str | None) -> tuple[int, int] | None:
    if not raw or not raw.strip():
        return (0, 0)
    m = _TIME_RE.match(raw.strip())
    if m is None:
        return None
    hour, minute = int(m.group(1)), int(m.group(2))
    sec = int(m.group(3)) if m.group(3) is not None else 0
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and sec == 0):
        return None
    return (hour, minute)


def _parse_start_date(raw: str | None) -> date | None:
    if not raw or not raw.strip():
        return None
    text = raw.strip()
    m_mdy = _MDY_DATE_RE.match(text)
    if m_mdy:
        month, day, year = int(m_mdy.group(1)), int(m_mdy.group(2)), int(m_mdy.group(3))
    else:
        m_iso = _ISO_DATE_RE.match(text)
        if not m_iso:
            return None
        year, month, day = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _parse_nonneg_int(raw: str | None, *, default: int = 0) -> int | None:
    if raw is None or not raw.strip():
        return default
    text = raw.strip()
    if not text.isdigit():
        return None
    return int(text)


def _schedule_info(workflow: WorkflowIR | None) -> dict[str, str]:
    if workflow is None or not workflow.schedule:
        return {}
    sched = {
        k.strip().lower(): str(v).strip()
        for k, v in workflow.schedule.items()
        if v is not None and str(v).strip() != ""
    }
    return sched if {k for k in sched if k != "scheduler_name"} else {}


def _schedule_type(sched: dict[str, str]) -> str:
    return (sched.get("scheduleoptions_scheduletype") or sched.get("scheduletype") or "").upper()


def describe_legacy_schedule(workflow: WorkflowIR | None) -> str:
    """Describe the PowerCenter schedule of ``workflow`` exactly as exported, for reviewers."""
    if workflow is None:
        return "none (mappings without a PowerCenter workflow)"
    sched = _schedule_info(workflow)
    if not sched:
        return "none in the export"
    sched_type = _schedule_type(sched) or "UNKNOWN SCHEDULETYPE"
    details = ", ".join(
        f"{key.upper()}={value}"
        for key, value in sorted(sched.items())
        if key not in {"scheduler_name", "scheduleoptions_scheduletype", "scheduletype"}
    )
    return f"{sched_type} ({details})" if details else sched_type


def legacy_schedule_runs_by_itself(workflow: WorkflowIR | None) -> bool:
    """Return True when the legacy scheduler started ``workflow`` without a person or caller."""
    sched = _schedule_info(workflow)
    return bool(sched) and _schedule_type(sched) != "ONDEMAND"


def translate_legacy_schedule(workflow: WorkflowIR | None) -> tuple[str | None, str | None]:
    """Translate the PowerCenter schedule of ``workflow`` into an exact Airflow schedule.

    Returns ``(schedule, None)`` for an exact cron translation, ``(None, None)`` when the
    workflow has no schedule of its own (on demand), and ``(None, reason)`` when no exact
    Airflow translation exists. Airflow evaluates the cron in the DAG time zone.
    """
    sched = _schedule_info(workflow)
    if not sched:
        return None, None

    def _fail(reason: str) -> tuple[None, str]:
        return None, reason

    sched_type = _schedule_type(sched)
    if sched_type == "ONDEMAND":
        return None, None

    end_type = (sched.get("endoptions_endtype") or "").upper()
    run_forever = (sched.get("endoptions_runforever") or "").upper()
    if end_type and end_type != "RUNFOREVER":
        return _fail(f"end option {end_type} is not supported")
    if run_forever and run_forever not in _TRUTHY_VALUES:
        return _fail(f"end option RUNFOREVER={run_forever} is not supported")

    if sched_type == "RUNONCE":
        return _fail("RUNONCE runs once at its start time and has no cadence to carry over")

    st = _parse_start_time(sched.get("startoptions_starttime"))
    if st is None:
        return _fail(f"invalid STARTTIME {sched.get('startoptions_starttime')!r}")
    start_hour, start_minute = st
    raw_start_date = sched.get("startoptions_startdate")
    start_date = _parse_start_date(raw_start_date)
    if raw_start_date and start_date is None:
        return _fail(f"invalid STARTDATE {raw_start_date!r}")
    if start_date is not None and start_date > DAG_START_DATE:
        return _fail(
            f"STARTDATE {raw_start_date} is after the DAG start_date {DAG_START_DATE.isoformat()}"
        )

    if sched_type == "RECURRING":
        days_raw = sched.get("recurring_days") if "recurring_days" in sched else sched.get("days")
        hours_raw = (
            sched.get("recurring_hours") if "recurring_hours" in sched else sched.get("hours")
        )
        mins_raw = (
            sched.get("recurring_minutes") if "recurring_minutes" in sched else sched.get("minutes")
        )
        if days_raw is None and hours_raw is None and mins_raw is None:
            return _fail("RECURRING schedule has no DAYS/HOURS/MINUTES interval")
        days = _parse_nonneg_int(days_raw)
        hours = _parse_nonneg_int(hours_raw)
        minutes = _parse_nonneg_int(mins_raw)
        if days is None or hours is None or minutes is None or (days == hours == minutes == 0):
            return _fail(
                f"invalid RECURRING interval days={days_raw!r} hours={hours_raw!r} "
                f"minutes={mins_raw!r}"
            )
        if days == 0 and hours == 0 and minutes > 0:
            if minutes == 1:
                return "* * * * *", None
            if 60 % minutes == 0:
                if start_minute % minutes == 0:
                    return f"*/{minutes} * * * *", None
                vals = ",".join(str(m) for m in range(start_minute % minutes, 60, minutes))
                return f"{vals} * * * *", None
            return _fail(f"every-{minutes}-minute cadence does not map to a 5-field cron")
        if days == 0 and hours > 0 and minutes == 0:
            if hours == 1:
                return f"{start_minute} * * * *", None
            if 24 % hours == 0:
                if start_hour % hours == 0:
                    return f"{start_minute} */{hours} * * *", None
                vals = ",".join(str(h) for h in range(start_hour % hours, 24, hours))
                return f"{start_minute} {vals} * * *", None
            return _fail(f"every-{hours}-hour cadence does not map to a 5-field cron")
        if days == 1 and hours == 0 and minutes == 0:
            return f"{start_minute} {start_hour} * * *", None
        if days == 7 and hours == 0 and minutes == 0:
            sd = _parse_start_date(sched.get("startoptions_startdate"))
            if sd is None:
                return _fail("weekly RECURRING schedule (DAYS=7) requires a valid STARTDATE")
            dow = (sd.weekday() + 1) % 7
            return f"{start_minute} {start_hour} * * {dow}", None
        return _fail(
            f"RECURRING interval days={days} hours={hours} minutes={minutes} "
            "cannot be represented as a 5-field cron"
        )

    if sched_type == "CUSTOM":
        subdaily_keys = (
            "dailyfrequency_runevery",
            "dailyfrequency_hours",
            "dailyfrequency_minutes",
        )
        if any(k in sched for k in subdaily_keys):
            return _fail("CUSTOM sub-daily repeat frequency is not supported")
        run_once = sched.get("dailyfrequency_runonce")
        if run_once is not None and not _is_truthy(run_once):
            return _fail(f"CUSTOM dailyfrequency_runonce={run_once!r} is not supported")
        freq = _parse_nonneg_int(sched.get("repeat_frequency"), default=1)
        if freq != 1:
            return _fail(f"CUSTOM repeat frequency {sched.get('repeat_frequency')!r} unsupported")
        repeat_type = (sched.get("repeat_type") or "").upper()
        if repeat_type == "DAILY":
            return f"{start_minute} {start_hour} * * *", None
        if repeat_type == "WEEKLY":
            dows = [
                str(code)
                for day_name, code in _WEEKDAY_CRON
                if _is_truthy(sched.get(f"weekly_{day_name}"))
            ]
            if not dows:
                return _fail("CUSTOM WEEKLY schedule has no weekday flags")
            return f"{start_minute} {start_hour} * * {','.join(dows)}", None
        if repeat_type == "MONTHLY":
            if any(k.startswith("monthlydayofweek_") for k in sched) or _is_truthy(
                sched.get("monthlydayofmonth_lastday")
            ):
                return _fail(
                    "CUSTOM MONTHLY day-of-week or last-day cannot be expressed in 5-field cron"
                )
            doms = [
                str(day)
                for day in range(1, 32)
                if _is_truthy(sched.get(f"monthlydayofmonth_day{day}"))
            ]
            if not doms:
                return _fail("CUSTOM MONTHLY schedule has no day-of-month flags")
            return f"{start_minute} {start_hour} {','.join(doms)} * *", None
        return _fail(f"CUSTOM repeat type {repeat_type or '<missing>'!r} is not supported")

    return _fail(f"unsupported SCHEDULETYPE {sched_type or '<missing>'!r}")


@dataclass(frozen=True)
class _Trigger:
    """The DAG schedule (None or a cron), the start date time zone (None: naive start date),
    and the legacy schedule text; the DAG templates write each with an escaping filter."""

    schedule: str | None
    timezone: str | None
    legacy_schedule: str
    problem: _DagProblem | None = None
    info: str | None = None


def _resolve_trigger(proposal: HierarchyProposal, workflow: WorkflowIR | None) -> _Trigger:
    """Apply the approved trigger model to the legacy schedule of ``workflow``.

    ``external_scheduler``: ``schedule=None``; the DAG documents the legacy schedule.
    ``airflow_schedule``: the exact translation of the legacy schedule in the reviewed time
    zone, or a fail-closed INF-DAG-006 problem when that is not possible.
    """
    trig = proposal.trigger
    legacy = describe_legacy_schedule(workflow)
    if trig.model == "external_scheduler":
        info = None
        if legacy_schedule_runs_by_itself(workflow):
            info = (
                f"Workflow {proposal.workflow_name} legacy schedule {legacy} is not in the DAG "
                "(trigger model external_scheduler): the external scheduler must start each run."
            )
        return _Trigger(None, None, legacy, info=info)

    schedule, reason = translate_legacy_schedule(workflow)

    def _blocked(why: str) -> _Trigger:
        return _Trigger(
            None,
            None,
            legacy,
            problem=_DagProblem(
                "INF-DAG-006",
                None,
                f"Workflow {proposal.workflow_name} trigger model airflow_schedule cannot carry "
                f"the legacy schedule {legacy} over exactly: {why}.",
            ),
        )

    if reason is not None:
        return _blocked(reason)
    if trig.airflow_schedule != schedule:
        return _blocked(
            f"the proposal says airflow_schedule={trig.airflow_schedule!r} but the export "
            f"translates to {schedule!r}; run propose again (airflow_schedule is read-only)"
        )
    if schedule is None:
        return _Trigger(None, None, legacy)
    if trig.timezone is None:
        return _blocked(
            "set trigger.timezone to the IANA time zone of the Integration Service, because "
            "Airflow evaluates the cron in the DAG time zone"
        )
    return _Trigger(schedule, trig.timezone, legacy)


def _extract_workflow_dbt_vars(workflow: WorkflowIR | None) -> dict[str, str]:
    """Extract user-defined WorkflowIR.variables ($$VAR) normalized for dbt_vars.

    PowerCenter exports built-in task/system variables with a single ``$`` prefix
    (for example ``$Start.Status``, ``$s_load.TgtSuccessRows``); only user-defined
    ``$$`` variables (or plain variable names without dots) become dbt vars.
    """
    if workflow is None or not workflow.variables:
        return {}
    result: dict[str, str] = {}
    for raw_name, value in sorted(workflow.variables.items()):
        name = raw_name.strip()
        if not name:
            continue
        if name.startswith("$$"):
            key = name.lstrip("$").lower()
        elif name.startswith("$") or "." in name:
            continue
        else:
            key = name.lower()
        if key:
            result[key] = value
    return result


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


def _build_dag_params_and_dbt_vars(
    workflow: WorkflowIR | None,
    explicit_dbt_vars: dict[str, str] | None,
    *,
    run_id_var: str | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Build Airflow DAG ``params`` and Cosmos ``ProjectConfig(dbt_vars=...)``."""
    wf_vars = _extract_workflow_dbt_vars(workflow)
    explicit = dict(explicit_dbt_vars or {})
    run_id_key_lower: str | None = None
    if run_id_var is not None:
        cleaned = run_id_var.strip()
        if not cleaned or not _DBT_VAR_NAME_RE.match(cleaned):
            raise ValueError(
                "run_id_var must be a valid dbt var identifier "
                f"(matching [A-Za-z_][A-Za-z0-9_]*), got {run_id_var!r}"
            )
        run_id_key_lower = cleaned.lower()
        if not any(k.lower() == run_id_key_lower for k in explicit):
            explicit[cleaned] = numeric_run_id_airflow_expr(cleaned)
    dag_params: dict[str, str] = {}
    merged_dbt_vars: dict[str, str] = {}
    for key, default_val in wf_vars.items():
        if key in explicit or (run_id_key_lower is not None and key == run_id_key_lower):
            continue
        # The value reaches dbt through {{ params.x }} and dbt renders var values as Jinja:
        # export text is escaped so dbt gets it back literally.
        dag_params[key] = jinja_text(default_val)
        if _PLAIN_IDENT_RE.fullmatch(key):
            merged_dbt_vars[key] = f"{{{{ params.{key} }}}}"
        else:
            merged_dbt_vars[key] = f"{{{{ params[{jinja_str(key)}] }}}}"
    for key, val in sorted(explicit.items()):
        merged_dbt_vars[key] = val
    return dag_params, merged_dbt_vars


def _flag(task: WorkflowTaskIR, attr: str) -> bool | None:
    raw = task.attributes.get(attr)
    if raw is None:
        return None
    return raw.strip().upper() in _TRUTHY_VALUES


@dataclass
class _DagProblem:
    code: str
    instance: str | None
    message: str


@dataclass
class _DagPlan:
    tasks: list[dict[str, Any]] = field(default_factory=list)
    gates: list[dict[str, Any]] = field(default_factory=list)
    edges: list[tuple[str, str]] = field(default_factory=list)
    instance_refs: dict[str, dict[str, Any]] = field(default_factory=dict)
    fail_parent_exempt: list[str] = field(default_factory=list)
    fail_parent_did_not_run: list[str] = field(default_factory=list)
    problems: list[_DagProblem] = field(default_factory=list)
    fail_parent_unknown: list[str] = field(default_factory=list)
    guard_var: str | None = None
    watcher_var: str = ""


class _VarNames:
    def __init__(self) -> None:
        self._used: set[str] = set()

    def unique(self, base: str) -> str:
        cand = _py_ident(base)
        if cand not in self._used:
            self._used.add(cand)
            return cand
        idx = 2
        while f"{cand}_{idx}" in self._used:
            idx += 1
        final = f"{cand}_{idx}"
        self._used.add(final)
        return final


def _session_selects(
    proposal: HierarchyProposal, session_mappings: list[str]
) -> tuple[dict[str, list[str]], list[str], set[str]]:
    """Split proposal models into per-mapping selects and a shared prerequisite select.

    A model needed (directly or through upstream refs) by two or more session mappings runs
    once in the shared group, before every session that needs it.
    """
    by_name = {pm.model_name: pm for pm in proposal.models}
    order = {pm.model_name: idx for idx, pm in enumerate(proposal.models)}
    staging = shared_staging_models(proposal)

    def _closure(mapping: str) -> set[str]:
        seen: set[str] = set()
        stack = [pm.model_name for pm in proposal.models if pm.source_mapping == mapping]
        while stack:
            name = stack.pop()
            if name in seen or name not in by_name:
                continue
            seen.add(name)
            stack.extend(by_name[name].upstream_refs)
        return seen

    needs = {m: _closure(m) for m in dict.fromkeys(session_mappings)}
    users: dict[str, set[str]] = {}
    for mapping, names in needs.items():
        for name in names:
            users.setdefault(name, set()).add(mapping)
    shared = {name for name, ms in users.items() if len(ms) > 1 and name not in staging}

    def _runnable(names: set[str]) -> list[str]:
        return sorted(
            (
                n
                for n in names
                if by_name[n].materialization != "ephemeral"
                and by_name[n].layer != "macros"
                and n not in staging
            ),
            key=order.__getitem__,
        )

    selects = {
        mapping: _runnable(
            {n for n in names if n not in shared and by_name[n].source_mapping == mapping}
        )
        for mapping, names in needs.items()
    }
    mappings_needing_shared = {
        mapping for mapping, names in needs.items() if names & shared
    }
    return selects, _runnable(shared), mappings_needing_shared


def _attach_staging_gate(plan: _DagPlan, gate_var: str) -> None:
    """Make every dbt group that reads a shared staging view wait for its build (#90)."""
    readers = [t["var_name"] for t in plan.tasks if t["kind"] == "dbt_group" and t["reads"]]
    if not readers:
        return
    plan.tasks.insert(0, {"kind": "staging_gate", "var_name": gate_var, "task_id": gate_var})
    plan.edges.extend((gate_var, reader) for reader in readers)


def _attach_fail_closed_guard(
    plan: _DagPlan,
    names: _VarNames,
    proposal: HierarchyProposal,
    *,
    unmatched_blocked: Collection[str],
    blocking_errors: tuple[str, ...],
) -> None:
    for mp_name in sorted(set(unmatched_blocked)):
        msg = f"Workflow {proposal.workflow_name} (mapping {mp_name}) is blocked in conversion."
        plan.problems.append(_DagProblem("INF-DAG-002", mp_name, msg))
    for err_msg in blocking_errors:
        plan.problems.append(_DagProblem("INF-DAG-002", None, err_msg))
    if plan.problems:
        plan.guard_var = names.unique("informatica_fail_closed_guard")
        has_upstream = {dst for _, dst in plan.edges}
        roots = [
            v
            for v in [
                *(t["var_name"] for t in plan.tasks),
                *(g["var_name"] for g in plan.gates),
            ]
            if v not in has_upstream
        ]
        plan.edges[:0] = [(plan.guard_var, r) for r in roots]
    plan.watcher_var = names.unique("informatica_fail_parent_watcher")


def _plan_mixed_dag(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    *,
    selector_tag: str,
    blocked_mappings: frozenset[str],
    blocking_errors: tuple[str, ...] = (),
    schedule_problem: _DagProblem | None = None,
) -> _DagPlan:
    plan = _DagPlan()
    if schedule_problem is not None:
        plan.problems.append(schedule_problem)
    names = _VarNames()
    staging_gate_var = names.unique(SHARED_STAGING_GATE)
    staging = shared_staging_models(proposal)
    wf_slug = _slugify(proposal.workflow_name)
    offload_set = set(proposal.offload_tasks)
    matched_blocked: set[str] = set()

    def _offload_entry(var: str, mapping: str) -> dict[str, Any]:
        return {
            "kind": "offload",
            "var_name": var,
            "task_id": var,
            "mapping_name": mapping,
            "pipeline_file_literal": repr(hop_pipeline_relpath(mapping)),
        }

    if workflow is None or not workflow.tasks:
        for mp_name in proposal.offload_tasks:
            var = names.unique(mp_name)
            if mp_name in blocked_mappings:
                matched_blocked.add(mp_name)
                msg = (
                    f"Workflow {proposal.workflow_name} (mapping {mp_name}) "
                    "is blocked in conversion."
                )
                plan.problems.append(_DagProblem("INF-DAG-002", mp_name, msg))
                plan.tasks.append(
                    {
                        "kind": "fail_closed",
                        "var_name": var,
                        "task_id": var,
                        "message_literal": airflow_literal(msg),
                    }
                )
            else:
                plan.tasks.append(_offload_entry(var, mp_name))
            plan.instance_refs[mp_name] = {"task_id": var, "is_group": False}
        if proposal.models:
            var = names.unique(f"dbt_{wf_slug}")
            models = runnable_models(proposal)
            reads = group_reads(proposal, models, staging) if models else []
            plan.tasks.append(
                {
                    "kind": "dbt_group",
                    "var_name": var,
                    "task_id": var,
                    "select": models or sorted(staging),
                    "reads": reads,
                }
            )
            plan.instance_refs[var] = {"task_id": var, "is_group": True}
        _attach_staging_gate(plan, staging_gate_var)
        _attach_fail_closed_guard(
            plan,
            names,
            proposal,
            unmatched_blocked=blocked_mappings - matched_blocked,
            blocking_errors=blocking_errors,
        )
        return plan

    start_names = {t.instance_name for t in workflow.tasks if t.task_type.lower() == "start"}
    non_start = [t for t in workflow.tasks if t.task_type.lower() != "start"]
    command_specs = {spec.instance_name: spec for spec in proposal.command_tasks}
    session_mappings = [
        t.mapping_name
        for t in non_start
        if t.task_type.lower() == "session" and t.mapping_name and t.mapping_name not in offload_set
    ]
    selects, shared_select, needs_shared = _session_selects(proposal, session_mappings)
    has_models = {pm.source_mapping for pm in proposal.models}

    var_by_instance: dict[str, str] = {}
    lower_lookup: dict[str, str] = {}
    shared_consumers: list[str] = []

    for t in non_start:
        var = names.unique(t.instance_name)
        var_by_instance[t.instance_name] = var
        lower_lookup.setdefault(t.instance_name.lower(), t.instance_name)
        ttype = t.task_type.lower()
        is_group = False

        fail_parent = _flag(t, FAIL_PARENT_ATTR)
        if fail_parent is False:
            plan.fail_parent_exempt.append(var)
        elif fail_parent is None:
            plan.fail_parent_unknown.append(t.instance_name)
        if _flag(t, FAIL_PARENT_DID_NOT_RUN_ATTR):
            plan.fail_parent_did_not_run.append(t.instance_name)

        if ttype == "session" and t.mapping_name in blocked_mappings:
            mapping = t.mapping_name or ""
            matched_blocked.add(mapping)
            msg = (
                f"Session {t.instance_name} (mapping {mapping or '<unresolved>'}) "
                "is blocked in conversion."
            )
            plan.problems.append(_DagProblem("INF-DAG-002", t.instance_name, msg))
            plan.tasks.append(
                {
                    "kind": "fail_closed",
                    "var_name": var,
                    "task_id": var,
                    "message_literal": airflow_literal(msg),
                }
            )
            if mapping in needs_shared:
                shared_consumers.append(var)
        elif ttype == "session" and t.mapping_name in offload_set:
            plan.tasks.append(_offload_entry(var, t.mapping_name or ""))
        elif ttype == "session":
            mapping = t.mapping_name or ""
            select = selects.get(mapping, [])
            if not mapping or mapping not in has_models:
                msg = (
                    f"Session {t.instance_name} (mapping {mapping or '<unresolved>'}) "
                    "has no dbt models or offload task in the approved proposal."
                )
                plan.problems.append(_DagProblem("INF-DAG-002", t.instance_name, msg))
                plan.tasks.append(
                    {"kind": "fail_closed", "var_name": var, "task_id": var,
                     "message_literal": airflow_literal(msg)}
                )
            elif select:
                is_group = True
                plan.tasks.append(
                    {"kind": "dbt_group", "var_name": var, "task_id": var, "select": select,
                     "mapping_name": mapping, "reads": group_reads(proposal, select, staging)}
                )
            else:
                plan.tasks.append(
                    {"kind": "empty", "var_name": var, "task_id": var,
                     "task_type": "Session (ephemeral or shared models only)",
                     "original_name": t.instance_name}
                )
            if mapping in needs_shared:
                shared_consumers.append(var)
        elif is_command_task(t):
            spec = command_specs.get(t.instance_name)
            key = command_override_key(
                proposal.folder_name, proposal.workflow_name, t.instance_name
            )
            if spec is not None and spec.replacement_command is not None:
                plan.tasks.append(
                    {
                        "kind": "command",
                        "var_name": var,
                        "task_id": var,
                        "bash_literal": py_str(spec.replacement_command),
                        "original_name": t.instance_name,
                    }
                )
            else:
                reason = (
                    "is not listed in the approved proposal; run propose again and review it"
                    if spec is None
                    else "has no reviewed replacement command"
                )
                msg = (
                    f"Command task {t.instance_name} {reason}. Its legacy commands ran on the "
                    "Informatica host and are not run on Airflow; set overrides.yml "
                    f"command_overrides[{key!r}] to the reviewed replacement command."
                )
                plan.problems.append(_DagProblem("INF-DAG-007", t.instance_name, msg))
                plan.tasks.append(
                    {
                        "kind": "fail_closed",
                        "var_name": var,
                        "task_id": var,
                        "message_literal": airflow_literal(msg),
                    }
                )
        elif ttype == "email":
            plan.tasks.append(
                {
                    "kind": "empty",
                    "var_name": var,
                    "task_id": var,
                    "task_type": t.task_type,
                    "original_name": t.instance_name,
                }
            )
        elif re.sub(r"[\s_-]+", "", ttype) == "eventwait":
            event_type = (_attr_ci(t, "Event Type") or "").strip().lower()
            user_event = (_attr_ci(t, "User Defined Event", "Event Name") or "").strip()
            filepath = (_attr_ci(t, "Filewatch name", "File Watch Name") or "").strip()
            delete_flag = _attr_ci(t, "Delete filewatch file")
            ew_reason: str | None = None
            if "user" in event_type or (user_event and not filepath):
                ew_reason = "user-defined EventWait has no Airflow FileSensor equivalent"
            elif not filepath:
                ew_reason = "EventWait has no Filewatch name attribute"
            elif "$" in filepath or any(ch in filepath for ch in ("\n", "\r")):
                ew_reason = (
                    f"EventWait filewatch path {filepath!r} uses runtime variables or "
                    "unsafe characters"
                )
            elif _is_truthy(delete_flag):
                ew_reason = (
                    "EventWait sets Delete filewatch file=YES, which FileSensor does not perform"
                )
            if ew_reason is None:
                plan.tasks.append(
                    {
                        "kind": "file_sensor",
                        "var_name": var,
                        "task_id": var,
                        "filepath_literal": airflow_literal(filepath),
                    }
                )
            else:
                msg = (
                    f"EventWait task {t.instance_name} cannot run faithfully in Airflow: "
                    f"{ew_reason}."
                )
                plan.problems.append(_DagProblem("INF-DAG-005", t.instance_name, msg))
                plan.tasks.append(
                    {
                        "kind": "fail_closed",
                        "var_name": var,
                        "task_id": var,
                        "message_literal": airflow_literal(msg),
                    }
                )
        else:
            cond = (_attr_ci(t, "Decision Condition") or "").strip()
            cond_detail = f" (condition={cond!r})" if cond else ""
            msg = (
                f"{t.task_type} task {t.instance_name}{cond_detail} cannot run faithfully in "
                "Airflow; implement the control-flow logic manually before running this DAG."
            )
            plan.problems.append(_DagProblem("INF-DAG-005", t.instance_name, msg))
            plan.tasks.append(
                {
                    "kind": "fail_closed",
                    "var_name": var,
                    "task_id": var,
                    "message_literal": airflow_literal(msg),
                }
            )
        plan.instance_refs[t.instance_name] = {"task_id": var, "is_group": is_group}

    if shared_select and shared_consumers:
        shared_var = names.unique("shared_models")
        plan.tasks.insert(
            0,
            {"kind": "dbt_group", "var_name": shared_var, "task_id": shared_var,
             "select": shared_select, "mapping_name": "<shared by several sessions>",
             "reads": group_reads(proposal, shared_select, staging)},
        )
        plan.edges.extend((shared_var, consumer) for consumer in shared_consumers)

    def _resolve(inst: str) -> str | None:
        if inst in var_by_instance:
            return inst
        return lower_lookup.get(inst.lower())

    links_by_target: dict[str, list[Any]] = {}
    for lk in workflow.links:
        links_by_target.setdefault(lk.to_task, []).append(lk)

    task_by_name = {t.instance_name: t for t in non_start}
    for target_name, links in links_by_target.items():
        target = _resolve(target_name)
        if target is None:
            if target_name not in start_names:
                plan.problems.append(
                    _DagProblem(
                        "INF-DAG-004", target_name,
                        f"WORKFLOWLINK targets unknown task instance {target_name}.",
                    )
                )
            continue
        target_var = var_by_instance[target]
        and_mode = _flag(task_by_name[target], TREAT_INPUTLINK_AS_AND_ATTR) is not False
        gate_links: list[dict[str, Any]] = []
        direct_sources: list[str] = []
        unsupported: list[str] = []
        for lk in links:
            cond_text = " ".join((lk.condition or "").split())
            dnf = parse_link_condition(lk.condition)
            src = _resolve(lk.from_task)
            from_start = lk.from_task in start_names
            if src is None and not from_start:
                unsupported.append(
                    f"link {lk.from_task} -> {target}: unknown source task instance"
                )
                continue
            if dnf is not None:
                for clause in dnf:
                    for atom in clause:
                        resolved = _resolve(atom["instance"])
                        if resolved is None:
                            dnf = None
                            break
                        atom["instance"] = resolved
                    if dnf is None:
                        break
            if from_start:
                if dnf == [] or (
                    dnf is not None
                    and len(dnf) == 1
                    and all(
                        a["instance"] in start_names and a["status"] == "SUCCEEDED"
                        and not a["negate"]
                        for a in dnf[0]
                    )
                ):
                    gate_links.append({"from": None, "dnf": []})
                    continue
                unsupported.append(f"link {lk.from_task} -> {target}: {cond_text}")
                continue
            if dnf is None:
                unsupported.append(f"link {lk.from_task} -> {target}: {cond_text}")
                continue
            assert src is not None
            is_simple = (
                len(dnf) == 1
                and len(dnf[0]) == 1
                and dnf[0][0] == {"instance": src, "negate": False, "status": "SUCCEEDED"}
            )
            if is_simple:
                direct_sources.append(src)
            gate_links.append({"from": src, "dnf": dnf})

        if unsupported:
            msg = (
                f"Task {target} cannot start: WORKFLOWLINK condition(s) cannot be evaluated "
                "faithfully in Airflow: " + "; ".join(unsupported)
                + ". Implement the condition in the DAG by hand before running it."
            )
            plan.problems.append(_DagProblem("INF-DAG-001", target, msg))
            gate_var = names.unique(f"{target_var}__link_gate")
            plan.gates.append(
                {"var_name": gate_var, "task_id": gate_var, "kind": "unsupported",
                 "message_literal": airflow_literal(msg)}
            )
            for lk in links:
                src = _resolve(lk.from_task)
                if src is not None:
                    plan.edges.append((var_by_instance[src], gate_var))
            plan.edges.append((gate_var, target_var))
            continue

        real_links = [gl for gl in gate_links if gl["from"] is not None]
        if not real_links:
            continue
        if and_mode and len(direct_sources) == len(real_links):
            plan.edges.extend(
                (var_by_instance[s], target_var) for s in dict.fromkeys(direct_sources)
            )
            continue
        gate_var = names.unique(f"{target_var}__link_gate")
        plan.gates.append(
            {"var_name": gate_var, "task_id": gate_var, "kind": "status",
             "target": target, "and_mode": and_mode, "links": gate_links}
        )
        for src in dict.fromkeys(gl["from"] for gl in real_links):
            plan.edges.append((var_by_instance[src], gate_var))
        for clause in (c for gl in real_links for c in gl["dnf"]):
            for atom in clause:
                src_var = var_by_instance[atom["instance"]]
                if (src_var, gate_var) not in plan.edges:
                    plan.edges.append((src_var, gate_var))
        plan.edges.append((gate_var, target_var))

    _attach_staging_gate(plan, staging_gate_var)
    _attach_fail_closed_guard(
        plan,
        names,
        proposal,
        unmatched_blocked=blocked_mappings - matched_blocked,
        blocking_errors=blocking_errors,
    )
    return plan


def _plan_needs_mixed(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    blocked: frozenset[str],
    blocking_errors: Collection[str] = (),
    schedule_problem: _DagProblem | None = None,
) -> bool:
    if proposal.offload_tasks or blocked or blocking_errors or schedule_problem is not None:
        return True
    if group_reads(proposal, runnable_models(proposal), shared_staging_models(proposal)):
        return True
    if workflow is None:
        return False
    non_start = [t for t in workflow.tasks if t.task_type.lower() != "start"]
    if len(non_start) != 1 or non_start[0].task_type.lower() != "session":
        return True
    only = non_start[0]
    if only.mapping_name not in {pm.source_mapping for pm in proposal.models}:
        return True
    start_names = {t.instance_name for t in workflow.tasks if t.task_type.lower() == "start"}
    for lk in workflow.links:
        if lk.from_task not in start_names or lk.to_task != only.instance_name:
            return True
        if parse_link_condition(lk.condition) != []:
            return True
    return False


def _manifest_slices(
    proposal: HierarchyProposal, plan: _DagPlan | None, selector_tag: str
) -> dict[str, dict[str, list[str]]]:
    """DBT_MANIFEST_SLICES of the DAG: the models and shared staging reads of each group."""
    if plan is None:
        dbt_group_id = f"dbt_{_slugify(selector_tag)}"
        return {dbt_group_id: {"models": runnable_models(proposal), "reads": []}}
    return {
        t["task_id"]: {"models": list(t["select"]), "reads": list(t["reads"])}
        for t in plan.tasks
        if t["kind"] == "dbt_group"
    }


def dag_manifest_slices(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    *,
    blocked_mappings: Collection[str] = (),
    blocking_errors: Collection[str] = (),
) -> dict[str, dict[str, list[str]]]:
    """DBT_MANIFEST_SLICES that emit_cosmos_dag writes for these arguments (#90)."""
    plan, selector_tag, _ = _build_plan(proposal, workflow, blocked_mappings, blocking_errors)
    return _manifest_slices(proposal, plan, selector_tag)


def _build_plan(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    blocked_mappings: Collection[str],
    blocking_errors: Collection[str] = (),
) -> tuple[_DagPlan | None, str, _Trigger]:
    dag_id = resolve_cosmos_dag_id(proposal)
    selector_tag = (
        proposal.selectors[0].name
        if proposal.selectors
        else (dag_id if dag_id.startswith("wf_") else f"wf_{dag_id}")
    )
    blocked = frozenset(blocked_mappings)
    errors = tuple(dict.fromkeys(blocking_errors))
    trigger = _resolve_trigger(proposal, workflow)
    if not _plan_needs_mixed(proposal, workflow, blocked, errors, trigger.problem):
        return None, selector_tag, trigger
    return (
        _plan_mixed_dag(
            proposal,
            workflow,
            selector_tag=selector_tag,
            blocked_mappings=blocked,
            blocking_errors=errors,
            schedule_problem=trigger.problem,
        ),
        selector_tag,
        trigger,
    )


def cosmos_dag_diagnostics(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    *,
    blocked_mappings: Collection[str] = (),
    blocking_errors: Collection[str] = (),
) -> list[ConversionDiagnostic]:
    """Return diagnostics for the DAG that emit_cosmos_dag generates for this workflow.

    INF-DAG-001/002/004/005/006/007 are blocking: the emitted DAG contains a fail-closed
    guard task. INF-DAG-008 (INFO) records a legacy schedule left to an external scheduler.
    Pass the same ``blocked_mappings`` and ``blocking_errors`` as to emit_cosmos_dag.
    """
    plan, _, trigger = _build_plan(proposal, workflow, blocked_mappings, blocking_errors)
    artifact = f"{proposal.folder_name}/{proposal.workflow_name}"
    info = (
        [
            ConversionDiagnostic.from_code(
                "INF-DAG-008", source_artifact=artifact, message=trigger.info
            )
        ]
        if trigger.info
        else []
    )
    if plan is None:
        return info
    diags = info + [
        ConversionDiagnostic.from_code(
            p.code, source_artifact=artifact, node_name=p.instance, message=p.message
        )
        for p in plan.problems
    ]
    if plan.fail_parent_unknown:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-DAG-003",
                source_artifact=artifact,
                message=(
                    f"{FAIL_PARENT_ATTR} is not in the workflow IR for "
                    f"{len(plan.fail_parent_unknown)} task instance(s); the DAG treats them "
                    "as YES and fails the run when they fail."
                ),
            )
        )
    return diags


def _dag_doc_md(proposal: HierarchyProposal, trigger: _Trigger) -> str:
    trig = proposal.trigger
    if trig.model == "external_scheduler":
        how = (
            "An external scheduler (for example BMC Control-M) starts each run through the "
            "Airflow API; the DAG has no schedule of its own."
        )
    else:
        how = (
            "Airflow starts runs on the legacy schedule carried over as "
            f"`{trig.airflow_schedule}` in time zone `{trig.timezone}`."
        )
    return (
        f"Informatica workflow `{proposal.folder_name}/{proposal.workflow_name}`.\n\n"
        f"Trigger model (approved in the proposal): `{trig.model}`. {how}\n\n"
        f"Legacy PowerCenter schedule replaced by this DAG: `{trigger.legacy_schedule}`.\n\n"
        f"max_active_runs: {trig.max_active_runs}."
    )


def proposal_reads_shared_staging(proposal: HierarchyProposal) -> bool:
    """True when a dbt group of the proposal's DAG reads a shared staging view (#90)."""
    return bool(group_reads(proposal, runnable_models(proposal), shared_staging_models(proposal)))


def emit_shared_staging_dag(
    relative_path: Path,
    *,
    dbt_project_path: str = DEFAULT_DBT_PROJECT_PATH,
    dbt_executable_path: str = DEFAULT_DBT_EXECUTABLE_PATH,
    profile_name: str = "corporate_dwh",
    target_name: str = DEFAULT_DBT_TARGET,
    profiles_yml_path: str = DEFAULT_PROFILES_YML_PATH,
) -> EmittedFile:
    """Generate the DAG that builds every shared staging view once per deployment (#90).

    It has no ``Source:`` header: it belongs to no workflow. The views and their versions come
    from ``target/dag_manifests/shared_staging.json``, which `inf2dbt dag-manifests` writes.
    """
    check_dag_deployment(
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        target_name=target_name,
    )
    body = render_template(
        "shared_staging_dag.py.j2",
        tool="inf2dbt",
        shared_staging_dag_id=SHARED_STAGING_DAG_ID,
        shared_staging_variable=SHARED_STAGING_VARIABLE,
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        profile_name=profile_name,
        target_name=target_name,
        doc_md=(
            "Builds the shared staging views of the migrated PowerCenter workflows once per "
            "deployment. Trigger it after each deployment of the dbt project, "
            "`target/dag_manifests` and the DAGs; the DAGs that read a view wait in "
            "`shared_staging_gate` until it is built."
        ),
        tags=["informatica_migration", "shared_staging"],
    )
    content = with_provenance_lines(
        relative_path,
        ["# Generated by inf2dbt: builds the shared staging views of every workflow DAG."],
        body,
    )
    ast.parse(content, filename=str(relative_path))
    return EmittedFile(relative_path=relative_path, content=content, file_kind="cosmos_dag")


def emit_cosmos_dag(
    proposal: HierarchyProposal,
    workflow: WorkflowIR | None,
    *,
    dbt_project_path: str = DEFAULT_DBT_PROJECT_PATH,
    dbt_executable_path: str = DEFAULT_DBT_EXECUTABLE_PATH,
    profile_name: str = "corporate_dwh",
    target_name: str = DEFAULT_DBT_TARGET,
    profiles_yml_path: str = DEFAULT_PROFILES_YML_PATH,
    dbt_vars: dict[str, str] | None = None,
    run_id_var: str | None = None,
    hop_project_dir: str = "/opt/hop/projects/enterprise_dwh",
    hop_run_script: str = "/opt/hop/hop-run.sh",
    hop_run_config: str = "local",
    blocked_mappings: Collection[str] = (),
    blocking_errors: Collection[str] = (),
) -> EmittedFile:
    """Generate a corporate air-gapped Airflow DbtDag or mixed DbtTaskGroup Python file.

    ``blocked_mappings`` names mappings whose conversion is blocked, and ``blocking_errors``
    carries project- or workflow-level conversion errors: any of them forces a fail-closed
    guard task upstream of all runnable tasks so the DAG never reports success.
    """
    check_dag_deployment(
        dbt_project_path=dbt_project_path,
        dbt_executable_path=dbt_executable_path,
        profiles_yml_path=profiles_yml_path,
        target_name=target_name,
    )
    for label, value in (("hop_project_dir", hop_project_dir), ("hop_run_script", hop_run_script)):
        check_deployment_path(label, value)
    if not _SAFE_PATH_RE.match(hop_run_config):
        raise ValueError(f"hop_run_config must be a plain name: {hop_run_config!r}")

    dag_rel_path = resolve_cosmos_dag_path(proposal)
    dag_id = resolve_cosmos_dag_id(proposal, dag_rel_path)
    dag_var_name = _py_ident(dag_id, prefix="dag_")
    domain_tag = f"domain_{_slugify(proposal.folder_name or 'default')}"
    tags = ["informatica_migration", domain_tag]
    source_sha = workflow.source_sha256 if workflow else ""

    plan, selector_tag, trigger = _build_plan(
        proposal, workflow, blocked_mappings, blocking_errors
    )
    dag_params, merged_dbt_vars = _build_dag_params_and_dbt_vars(
        workflow, dbt_vars, run_id_var=run_id_var
    )

    common: dict[str, Any] = {
        "dbt_project_path": dbt_project_path,
        "dbt_executable_path": dbt_executable_path,
        "dag_var_name": dag_var_name,
        "dag_id": dag_id,
        "schedule": trigger.schedule,
        "start_date": [DAG_START_DATE.year, DAG_START_DATE.month, DAG_START_DATE.day],
        "start_date_tz": trigger.timezone,
        "uses_pendulum": trigger.timezone is not None,
        "trigger_model": proposal.trigger.model,
        "max_active_runs": proposal.trigger.max_active_runs,
        "legacy_schedule": trigger.legacy_schedule,
        "dag_doc_md": _dag_doc_md(proposal, trigger),
        "dag_params": dag_params,
        "dbt_vars": merged_dbt_vars,
        "profile_name": profile_name,
        "target_name": target_name,
        "profiles_yml_path": profiles_yml_path,
        "tags": tags,
        "tool": "inf2dbt",
        "shared_staging_dag_id": SHARED_STAGING_DAG_ID,
        "shared_staging_variable": SHARED_STAGING_VARIABLE,
        "shared_staging_timeout_seconds": SHARED_STAGING_TIMEOUT_SECONDS,
    }
    manifest_slices = _manifest_slices(proposal, plan, selector_tag)
    if plan is None:
        (dbt_group_id,) = manifest_slices
        body = render_template(
            "cosmos_dbt_dag.py.j2",
            selector_tag=selector_tag,
            dbt_group_id=dbt_group_id,
            manifest_slices=manifest_slices,
            has_shared_reads=False,
            **common,
        )
    else:
        all_vars = [t["var_name"] for t in plan.tasks] + [g["var_name"] for g in plan.gates]
        if plan.guard_var:
            all_vars.append(plan.guard_var)
        has_downstream = {src for src, _ in plan.edges}
        leaves = [v for v in all_vars if v not in has_downstream]
        body = render_template(
            "cosmos_mixed_dag.py.j2",
            tasks=plan.tasks,
            gates=[
                {
                    **g,
                    "links_literal": airflow_literal(g.get("links", [])),
                    "target_literal": airflow_literal(g.get("target", "")),
                }
                for g in plan.gates
            ],
            edges=list(dict.fromkeys(plan.edges)),
            leaves=leaves,
            guard_var=plan.guard_var,
            guard_message_literal=airflow_literal(
                "Informatica workflow "
                f"{proposal.workflow_name} cannot run faithfully on Airflow: "
                + " | ".join(p.message for p in plan.problems)
            ),
            watcher_var=plan.watcher_var,
            instance_refs_literal=py_literal(plan.instance_refs),
            fail_parent_exempt_literal=py_literal(sorted(plan.fail_parent_exempt)),
            fail_parent_did_not_run_literal=py_literal(sorted(plan.fail_parent_did_not_run)),
            has_offload=any(t["kind"] == "offload" for t in plan.tasks),
            has_file_sensor=any(t["kind"] == "file_sensor" for t in plan.tasks),
            has_command=any(t["kind"] == "command" for t in plan.tasks),
            manifest_slices=manifest_slices,
            has_shared_reads=any(g["reads"] for g in manifest_slices.values()),
            hop_project_dir_variable=HOP_PROJECT_DIR_VARIABLE,
            hop_run_script_variable=HOP_RUN_SCRIPT_VARIABLE,
            hop_run_config_variable=HOP_RUN_CONFIG_VARIABLE,
            hop_project_dir=hop_project_dir,
            hop_run_script=hop_run_script,
            hop_run_config=hop_run_config,
            **common,
        )

    content = attach_provenance_header(
        dag_rel_path,
        body,
        folder=proposal.folder_name,
        workflow=proposal.workflow_name,
        engine="cosmos_emitter",
        source_sha256=source_sha,
    )

    ast.parse(content, filename=str(dag_rel_path))

    return EmittedFile(
        relative_path=dag_rel_path,
        content=content,
        file_kind="cosmos_dag",
    )
