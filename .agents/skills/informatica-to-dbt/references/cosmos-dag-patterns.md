# Corporate Air-Gapped Apache Airflow + astronomer-cosmos Patterns

Load this reference when generating or customizing Airflow orchestration DAGs from PowerCenter `WorkflowIR` definitions.

## Mandatory Air-Gapped Standards

1. **Zero Runtime Network Egress:**
   Always configure `ExecutionMode.LOCAL` pointing to the pre-installed `dbt-core v1` binary (`DBT_EXECUTABLE_PATH`) and `LoadMode.DBT_MANIFEST` pointing to the group's manifest slice under `target/dag_manifests/` (see "DAG Layout at Estate Scale" below).
   Never invoke `dbt deps` or remote package downloads inside Airflow scheduler or worker tasks: every `ProjectConfig` sets `install_dbt_deps=False`, so the packages come from the deployed `dbt_packages/` (see airgap-deployment.md "Step 6").
2. **Explicit Trigger Model:**
   Every DAG follows the `trigger` block of its approved proposal (see "Trigger Model" below), with `catchup=False` and `max_active_runs=1` unless the reviewer sets `trigger.max_active_runs`.
3. **Airflow 3 Task SDK:**
   DAGs target Airflow 3 (the version pinned in `requirements-runtime.in`): operators and sensors come from `airflow.providers.standard`, and `DAG`, `TriggerRule`, `Variable` and the exceptions from `airflow.sdk`.
   Tasks cannot query the metadata database, so the link gates and fail-parent checks read the states of their own DAG run with `task_instance.get_task_states(...)` and fail when it returns nothing.
4. **Strict DAG Syntax Safety:**
   Every emitted DAG file under `airflow/dags/dag_<workflow>.py` must pass Python `ast.parse()` with zero syntax errors (`INF-VAL-003`).

## Deployment Paths

`DBT_PROJECT_PATH`, `DBT_EXECUTABLE_PATH`, the `profiles.yml` path and the dbt target in every DAG come from `convert --airflow-dbt-project-path --airflow-dbt-executable --airflow-profiles-yml --airflow-dbt-target` (same flags in odi2dbt).
Set them in the `convert` run, not in the DAG files: a hand-edited DAG is skipped by later runs.
The project at `--airflow-dbt-project-path` must contain `target/manifest.json` built by `dbt parse` and `target/dag_manifests/` written after it by `inf2dbt dag-manifests`.
With `--airflow-dags-dir <dir>`, DAG files go straight into `<dir>`; without it, into `<dbt-dir>/airflow/dags/`.
See [airgap-deployment.md](airgap-deployment.md) "Step 6" for the dbt venv, `profiles.yml`, the manifest build and the slices.

## DAG Layout at Estate Scale (#90)

There is one DAG per workflow, so blocked workflows and trigger settings stay separate.
Each Cosmos group loads only its own manifest slice, not the manifest of the whole estate, so the parse time of a DAG file does not grow with the estate.
Measured with Airflow 2.11.2 and Cosmos 1.16.0 on synthetic estates: at 500 mappings (334 workflow DAGs) the median parse time per DAG file fell from 0.24 s to 0.015 s, the slowest file from 9.7 s to 0.09 s, and the peak memory of one DagBag load from 6.9 GB to 0.17 GB (see the architecture doc for the method).

- **Slices:** each DAG file declares `DAG_ID` and `DBT_MANIFEST_SLICES = {"<group_id>": {"models": [...], "reads": [...]}}`, one entry per `DbtTaskGroup` (or one for a `DbtDag`).
  After `dbt parse`, `inf2dbt dag-manifests --dbt-dir <project> --airflow-dags-dir <dags>` reads those declarations without running the DAG files and writes one slice per group and `shared_staging.json` into `<project>/target/dag_manifests/`, replacing the whole folder.
- **Ephemeral models are not tasks:** the slice joins the dependencies through them.
  An ephemeral model with data tests stays as an empty task, so that its tests still run.
- **Shared staging views are built once:** a staging view over sources is a `read` of the groups that need it, not a task of any workflow DAG.
  One DAG, `inf2dbt__shared_staging` (`shared_staging_dag.py`, no `Source:` header), builds every such view with one `dbt run`, only when its version (a hash of its SQL, config, relation and sources) differs from the version it recorded in the Airflow Variable `inf2dbt__shared_staging_versions`.
  Trigger it once after each deployment; `dag_run.conf {"rebuild_all": true}` rebuilds every view.
  A view is recorded only after `dbt run` built it: while it builds, and after a failed build (with `rebuild_all` too), the DAGs that read it wait.
  A staging view over a table that an `OFFLOAD_ETL` session of the same workflow loads stays a task of that workflow.
  Models that several sessions of one workflow need (other than shared staging views) still run once in its `shared_models` group.
- **No consumer runs before its staging is built:** a workflow DAG whose groups read shared views has a `shared_staging_gate` (`PythonSensor`, `mode="reschedule"`) ahead of each such group.
  It waits until the recorded version of every view the DAG reads equals the deployed version, and fails after `SHARED_STAGING_TIMEOUT_SECONDS` (one hour); the fail-parent watcher then fails the run.

### Fail-closed slices

`dag-manifests` exits 1 and writes a blocked slice for a group, which its DAG refuses at import with the reason, when:

- a declared model is not a model or snapshot in the manifest, or is ephemeral;
- a model is a task in two groups (two DAGs would build the same table or view, for example one mapping in two workflows);
- a model needs a model that no DAG builds (the workflow that would build it is blocked, or its mapping is not converted);
- a model reads a shared staging view that its group does not declare;
- a read view cannot be built once: it is not a view, reads something other than sources, has data tests, uses `var()` or `env_var()`, has a `TODO(inf2dbt)` placeholder, or is a task of some DAG;
- a model file differs from the manifest (the manifest is older than the project files);
- a YAML file of the slice (tests, patches) or `dbt_project.yml` is newer than `target/manifest.json`, so `dbt parse` did not see it.

At import, each DAG also compares the SHA-256 of every file its slices depend on (`dbt_project.yml` too), and refuses a slice that `dag-manifests` wrote for another version of the DAG.
Each slice and `shared_staging.json` carry a `content_sha256` seal over their own content; a DAG refuses a file that was edited after `dag-manifests` wrote it, as `validate` refuses a generated file whose `Content-SHA256` header no longer matches.
`convert` already reports a model that two DAGs would build (`INF-DAG-009`: a staging model approved as a table, or a model in the DAGs of two workflows) and gives each of those DAGs the fail-closed guard.
A missing slice is an import error too, so a DAG never falls back to the whole manifest.
`inf2dbt validate --dbt-compile --airflow-dags-dir <dags>` runs the same checks on the manifest of its `dbt compile` and reports each blocked group as `INF-VAL-008` (gate `dag_manifests`).

## Trigger Model (`trigger` in the Proposal)

`propose` writes a `trigger` block into every proposal and shows it in the review document next to the legacy PowerCenter schedule.
The reviewer approves it with the rest of the proposal.

| Field | Who sets it | Meaning |
| :--- | :--- | :--- |
| `model` | Reviewer (initial value from `propose --trigger-model`, default `external_scheduler`) | `external_scheduler`: an external scheduler such as BMC Control-M starts each run through the Airflow API. `airflow_schedule`: Airflow starts runs on the legacy schedule. |
| `legacy_schedule` | Generator, read-only | The `SCHEDULEINFO` of the workflow exactly as exported, for example `RECURRING (..., RECURRING_DAYS=1, ..., STARTOPTIONS_STARTTIME=12:00)`. |
| `airflow_schedule` | Generator, read-only | The exact 5-field cron of the legacy schedule, or `null` with the reason in `airflow_schedule_problem`. |
| `timezone` | Reviewer (initial value from `propose --schedule-timezone`) | The IANA time zone of the Integration Service. Airflow evaluates the cron in this zone. |
| `max_active_runs` | Reviewer, default `1` | Concurrent runs of the DAG. PowerCenter runs a workflow once at a time unless concurrent runs are enabled. |

With `external_scheduler`, the DAG has `schedule=None` and documents the legacy schedule it replaces in `LEGACY_SCHEDULE` and the DAG `doc_md`.
`convert` reports `INF-DAG-008` (INFO) for each workflow whose legacy schedule the external scheduler must now reproduce: give that list to the Control-M team.

With `airflow_schedule`, the DAG gets `schedule='<cron>'` and `start_date=pendulum.datetime(2026, 1, 1, tz='<timezone>')`.
The DAG fails closed with `INF-DAG-006` when the legacy schedule has no exact cron (for example `RUNONCE`, an end date, a sub-daily `CUSTOM` repeat, the last day of the month, or a start date after 2026-01-01), when `timezone` is not set, or when `airflow_schedule` in the proposal differs from the translation of the export.
A workflow without a recurring schedule (`ONDEMAND` or no `SCHEDULEINFO`) gets `schedule=None` with either model.
With `catchup=False`, Airflow starts one run for the latest schedule interval as soon as the DAG is unpaused; unpause it right after a legacy run time to avoid an extra run during the parallel pilot.

## Pattern 1 - Single dbt Session Without Shared Staging Reads (`DbtDag`)

Use `DbtDag` when the workflow has exactly one dbt-converted `Session` task, linked from `Start` without a condition, and its models read no shared staging view:

```python
from datetime import datetime
from pathlib import Path

from cosmos import (
    DbtDag,
    ExecutionConfig,
    ExecutionMode,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)

DAG_ID = "wf_example"
DBT_GROUP_ID = "dbt_wf_example"
DBT_PROJECT_PATH = Path("/opt/airflow/dbt/enterprise_dwh")
DBT_EXECUTABLE_PATH = "/opt/airflow/venvs/dbt-core-v1/bin/dbt"
DBT_MANIFEST_SLICES = {"dbt_wf_example": {"models": ["dim_example"], "reads": []}}

wf_example = DbtDag(
    dag_id=DAG_ID,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Started by the external scheduler (Control-M) through the Airflow API
    catchup=False,
    max_active_runs=1,
    doc_md=DAG_DOC_MD,  # trigger model and the legacy PowerCenter schedule it replaces
    project_config=ProjectConfig(
        dbt_project_path=DBT_PROJECT_PATH,
        manifest_path=_dbt_manifest_slice(DBT_GROUP_ID),
    ),
    profile_config=ProfileConfig(
        profile_name="corporate_dwh",
        target_name="prod",
        profiles_yml_filepath=Path("/opt/airflow/dbt/profiles/profiles.yml"),
    ),
    execution_config=ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL,
        dbt_executable_path=DBT_EXECUTABLE_PATH,
    ),
    render_config=RenderConfig(
        load_method=LoadMode.DBT_MANIFEST,  # the slice is the selection
    ),
    tags=["informatica_migration", "domain_example"],
)
```

## Pattern 2 - Mixed Workflow (`DAG` + `DbtTaskGroup` + Offload / Non-SQL Tasks)

Use standard Airflow `DAG` combining `DbtTaskGroup` with sibling operators whenever a workflow has several sessions, reads shared staging views, or mixes dbt `Session` tasks with `OFFLOAD_ETL` (Apache Hop), `Command`, `Email`, `EventWait`, or `Decision` tasks (for example `wf_COMPTIME` or `wf_Pay_Calendar`):

| PowerCenter Task Type | Airflow Operator | Dependency Wiring |
| :--- | :--- | :--- |
| dbt `Session` | One `DbtTaskGroup` per session, loading the slice of that session's models (`DBT_MANIFEST_SLICES`) | Chained in `WORKFLOWLINK` order. Models that several sessions need run once in a `shared_models` group first. Shared staging views are built by the shared staging DAG; `shared_staging_gate` runs before each group that reads one. |
| `OFFLOAD_ETL` `Session` | `BashOperator` running only that mapping's pipeline: `<hop_project_dir>/pipelines/hop_<mapping>.hpl` | `hop_project_dir`, the `hop-run.sh` path and the run config come from the Airflow Variables `inf2dbt_hop_project_dir`, `inf2dbt_hop_run_script` and `inf2dbt_hop_run_config` (defaults from `convert --hop-project-dir/--hop-run-script/--hop-run-config`). The command refuses a relative base dir or a missing pipeline file. |
| `Command` | Fail-closed `PythonOperator` (`INF-DAG-007`) until reviewed; then a `BashOperator` subclass with no templated fields | Never runs the legacy `VALUEPAIR` commands. It runs only the reviewed replacement from `overrides.yml` `command_overrides`, verbatim and without Jinja rendering. The offload manifest lists each Command task and its review status. |
| `Email` / `Decision` / `EventWait` | `EmptyOperator` stub (or corporate `EmailOperator` / `FileSensor`) | Placeholder only: review before cutover. |

### Link conditions and fail-parent

- A `$<task>.Status = SUCCEEDED` link becomes a plain Airflow dependency.
- Other status conditions (`FAILED`, `<>`, `AND`/`OR`, unconditional links, `TREAT_INPUTLINK_AS_AND=NO`) go through a gate task that checks upstream task states and skips the target when the condition is false.
- A condition that cannot be evaluated faithfully (for example `TgtSuccessRows`, `$$` variables) makes the DAG fail closed: a guard task raises before anything runs, and convert reports `INF-DAG-001`/`002`/`004`.
- A session whose mapping is blocked in conversion also fails the DAG closed.
- A final watcher task is the only DAG leaf. It fails the run when any instance with `FAIL_PARENT_IF_INSTANCE_FAILS` (default YES) fails, and honors `FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN`.

## Passing Informatica Parameters (`$$VAR`)

Pass workflow or mapping variables into `ProjectConfig(dbt_vars={...})` sourced from Airflow DAG `params` or Airflow `Variable` lookups rather than hardcoding environment secrets inside SQL models.
