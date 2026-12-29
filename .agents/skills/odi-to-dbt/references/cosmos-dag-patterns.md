# Air-Gapped Airflow (`astronomer-cosmos`) DAG Patterns

## Corporate Standards Enforced by `cosmos_emitter.py`

- **Execution Mode:** `ExecutionMode.LOCAL` invoking the pre-installed on-premises `dbt-core v1` binary (`DBT_EXECUTABLE_PATH`).
- **Load Mode:** `LoadMode.DBT_MANIFEST` reading a small per-group manifest slice under `target/dag_manifests/` (zero runtime `dbt ls` parsing or internet access on Airflow schedulers); see "DAG Layout at Estate Scale" below.
- **No dbt deps at run time:** every `ProjectConfig` sets `install_dbt_deps=False`; the packages come from the deployed `dbt_packages/` (see airgap-deployment.md "Step 7").
- **Airflow 3 Task SDK:** DAGs target Airflow 3 (the version pinned in `requirements-runtime.in`): operators and sensors come from `airflow.providers.standard`, and `DAG`, `TriggerRule`, `Variable` and the exceptions from `airflow.sdk`. Tasks cannot query the metadata database, so the step gates and the package-status watcher read the states of their own DAG run with `task_instance.get_task_states(...)` and fail when it returns nothing.
- **Scheduling:** `schedule=None` with `catchup=False`, triggered externally by BMC Control-M (or corporate scheduler) via Airflow REST API / CLI, as the proposal's `trigger` block says.
- **Concurrency:** `max_active_runs` from `trigger.max_active_runs` (default `1`).
- **Selection:** each DAG declares in `DBT_MANIFEST_SLICES` the models its dbt group runs (the models and snapshots of the unit's `selectors.yml` selector, without ephemeral models and shared staging views), and the slice holds exactly those nodes and their tests.

## Deployment Paths

`DBT_PROJECT_PATH`, `DBT_EXECUTABLE_PATH`, `PROFILES_YML_PATH` and the dbt target in every DAG come from `convert --airflow-dbt-project-path --airflow-dbt-executable --airflow-profiles-yml --airflow-dbt-target` (same flags in inf2dbt).
Set them in the `convert` run, not in the DAG files: a hand-edited DAG is skipped by later runs.
The project at `--airflow-dbt-project-path` must contain `target/manifest.json` built by `dbt parse` and `target/dag_manifests/` written after it by `odi2dbt dag-manifests`.
With `--airflow-dags-dir <dir>`, DAG files go straight into `<dir>`; without it, into `<dbt-dir>/airflow/dags/`.
See [airgap-deployment.md](airgap-deployment.md) "Step 7" for the dbt venv, `profiles.yml`, the manifest build and the slices.

## DAG Layout at Estate Scale (#90)

There is one DAG per mapping (or per package that runs one mapping), so blocked units and trigger settings stay separate.
Each DAG loads only its own manifest slice, not the manifest of the whole estate, so the parse time of a DAG file does not grow with the estate.
Measured with Airflow 2.11.2 and Cosmos 1.16.0 on synthetic estates: at 500 mappings the median parse time per DAG file fell from 0.42 s to 0.007 s and the peak memory of one DagBag load from 6.8 GB to 0.16 GB (see the architecture doc for the method).

- **Slices:** each DAG file declares `DAG_ID` and `DBT_MANIFEST_SLICES = {"<group_id>": {"models": [...], "reads": [...]}}`.
  After `dbt parse`, `odi2dbt dag-manifests --dbt-dir <project> --airflow-dags-dir <dags>` reads those declarations without running the DAG files and writes one slice per group and `shared_staging.json` into `<project>/target/dag_manifests/`, replacing the whole folder.
- **Ephemeral models are not tasks:** the slice joins the dependencies through them.
  An ephemeral model with data tests stays as an empty task, so that its tests still run.
- **Shared staging views are built once:** a staging view over sources is a `read` of the DAGs that need it, not a task.
  One DAG, `odi2dbt__shared_staging` (`shared_staging_dag.py`, no `Source:` header), builds every such view with one `dbt run`, only when its version (a hash of its SQL, config, relation and sources) differs from the version it recorded in the Airflow Variable `odi2dbt__shared_staging_versions`.
  Trigger it once after each deployment; `dag_run.conf {"rebuild_all": true}` rebuilds every view.
  A view is recorded only after `dbt run` built it: while it builds, and after a failed build (with `rebuild_all` too), the DAGs that read it wait.
  A staging view over a source that an offload task of the same DAG loads stays a task of that DAG, after the offload.
- **No consumer runs before its staging is built:** a DAG that reads shared views has a `shared_staging_gate` (`PythonSensor`, `mode="reschedule"`) ahead of its dbt group.
  It waits until the recorded version of every view it reads equals the deployed version, and fails after `SHARED_STAGING_TIMEOUT_SECONDS` (one hour).
  In a package, the gate is the entry of the mapping step, so a step that fails there takes the KO branch like a failed mapping.

### Fail-closed slices

`dag-manifests` exits 1 and writes a blocked slice for a group, which its DAG refuses at import with the reason, when:

- a declared model is not a model or snapshot in the manifest, or is ephemeral;
- a model is a task in two groups (two DAGs would build the same table or view);
- a model needs a model that no DAG builds (the DAG that would build it is blocked, or its mapping is not converted);
- a model reads a shared staging view that its group does not declare;
- a read view cannot be built once: it is not a view, reads something other than sources, has data tests, uses `var()` or `env_var()`, has a `TODO(odi2dbt)` placeholder, or is a task of some DAG;
- a model file differs from the manifest (the manifest is older than the project files);
- a YAML file of the slice (tests, patches) or `dbt_project.yml` is newer than `target/manifest.json`, so `dbt parse` did not see it.

At import, each DAG also compares the SHA-256 of every file its slices depend on (`dbt_project.yml` too), and refuses a slice that `dag-manifests` wrote for another version of the DAG.
Each slice and `shared_staging.json` carry a `content_sha256` seal over their own content; a DAG refuses a file that was edited after `dag-manifests` wrote it, as `validate` refuses a generated file whose `Content-SHA256` header no longer matches.
`convert` already reports a model that two DAGs would build (`ODI-DAG-003`: a staging model approved as a table, or a model in the DAGs of two mappings) and gives each of those DAGs the fail-closed guard.
A missing slice is an import error too, so a DAG never falls back to the whole manifest.
`odi2dbt validate --airflow-dags-dir <dags>` runs the same checks on the manifest of its `dbt parse` and reports each blocked group as `ODI-VAL-010` (gate `dag_manifests`).

## Trigger Model (`trigger` in the Proposal)

Every proposal has the same `trigger` block as in inf2dbt, shown in the review document:

- `model` (reviewer): `external_scheduler` (default) or `airflow_schedule`.
- `legacy_schedule`, `airflow_schedule`, `airflow_schedule_problem` (read-only): an ODI package export carries no schedule, because ODI agent and load plan schedules are not part of it.
- `timezone` (reviewer): unused while there is no legacy schedule to carry over.
- `max_active_runs` (reviewer): default `1`.

With `external_scheduler`, the DAG has `schedule=None` and documents the trigger in `TRIGGER_MODEL`, `LEGACY_SCHEDULE` and the DAG `doc_md`; the enterprise scheduler must reproduce the cadence the ODI agent or load plan used.
`airflow_schedule` fails closed with `ODI-DAG-002`, because there is no exported schedule to carry over.

## Pattern 1 - Mapping Without Shared Staging Reads (`DbtDag`)

Used when the proposal has no offload tasks, no auxiliary package steps, and its models read no shared staging view:

```python
DAG_ID = "odi_<unit_slug>"
DBT_GROUP_ID = "dbt_<unit_slug>"
DBT_MANIFEST_SLICES = {"dbt_<unit_slug>": {"models": ["<model>", ...], "reads": []}}

dag = DbtDag(
    dag_id=DAG_ID,
    project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH, manifest_path=_dbt_manifest_slice(DBT_GROUP_ID)),
    profile_config=ProfileConfig(profile_name="corporate_dwh", target_name="prod", profiles_yml_filepath=PROFILES_YML_PATH),
    execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL, dbt_executable_path=DBT_EXECUTABLE_PATH),
    render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),  # the slice is the selection
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # trigger.max_active_runs
    doc_md=DAG_DOC_MD,  # trigger model and legacy schedule
    tags=["odi2dbt", "odi-12c", "dbt-core-v1"],
)
```

## Pattern 2 - Shared Staging Reads, Offload or Auxiliary Package Steps (`DbtTaskGroup`)

Used automatically whenever the models read a shared staging view, or `offload_tasks` or allowed variable `auxiliary_steps` (`StepType` in `V`, `VD`, `VR`, `VS`, `VE`) exist.
Packages containing non-variable step types (such as procedures `T`, ODI tools `O`/`OE`, scenarios `SE`, or 11g interfaces `F`) are rejected at `ingest` with `ODI-ING-016`, so an ODI OS command never becomes an Airflow shell task.

```python
with DAG(dag_id=DAG_ID, schedule=None, start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1) as dag:
    # Generated tasks fail until a person replaces them with dlt / Apache Hop / SparkSubmitOperator.
    # A no-op task would let dbt run on stale or missing data while the DAG reports success.
    t_offload = PythonOperator(task_id="offload_src_file", python_callable=_not_implemented, op_args=["offload dlt"])
    shared_staging_gate = PythonSensor(
        task_id="shared_staging_gate", python_callable=_shared_staging_built,
        mode="reschedule", poke_interval=60, timeout=SHARED_STAGING_TIMEOUT_SECONDS,
    )
    dbt_group = DbtTaskGroup(
        group_id=DBT_GROUP_ID,
        project_config=_PROJECT_CONFIG,  # manifest_path=_dbt_manifest_slice(DBT_GROUP_ID)
        profile_config=_PROFILE_CONFIG,
        execution_config=_EXECUTION_CONFIG,
        render_config=_RENDER_CONFIG,
    )
    t_offload >> dbt_group
    shared_staging_gate >> dbt_group
```

## Pattern 3 - Package With Several Mappings (`TriggerDagRunOperator`)

Each mapping of the package has its own DAG (pattern 1 or 2, named after the mapping).
A package DAG, `dag_package_<package_slug>.py`, starts those DAGs in the order of the package steps:

```python
DAG_ID = "odi_package_<package_slug>"
MAPPING_DAG_IDS = ["odi_<mapping_slug>", ...]

with DAG(dag_id=DAG_ID, schedule=None, start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1) as dag:
    t_step_1 = TriggerDagRunOperator(
        task_id="step_1_<step_slug>", trigger_dag_id="odi_<mapping_slug>",
        conf=MAPPING_RUN_CONF, wait_for_completion=True, fail_when_dag_is_paused=True, poke_interval=30,
    )
    ...
    t_step_1 >> t_step_2
```

- **Order:** the tasks follow `OkNextStep` and `KoNextStep`, with the same step gates and status watcher as pattern 2 when the package has a KO branch or two paths that join.
  A failed mapping without a KO step stops the package and fails the run.
- **Variable steps** are tasks that fail until a person implements them.
- **Start only the package DAG** from the external scheduler, and unpause the mapping DAGs before the first run: a step fails at once when its DAG is paused or does not exist.
- **One run id:** the package DAG passes its `dag_run.conf` on to each mapping DAG.
  With `run_id_var` it adds one run id for all of them (the start second of the package run, unless the conf has a value), as the steps of one ODI session share `SESS_NO`.
- **Worker slots:** a step holds a worker slot while it waits for its mapping DAG.
- **When it is written:** `convert` writes the package DAG when every mapping of the package has a DAG, and reports `ODI-DAG-004` until then.
  `validate` reports a package DAG that starts a DAG which is not there (`ODI-VAL-011`).
- **Data between steps:** a mapping that reads a table which an earlier step loads reads it as a dbt source, in the schema that ODI loads.
  `assess` reports each one (`ODI-ASM-013`); dbt must build the earlier model in that schema, or the source must point at the dbt schema.

## Fail-Closed Guard and the `validate` DAG Gate

When `convert` reports an `ERROR` for a mapping, its DAG gets a `PythonOperator` with `task_id="odi_fail_closed_guard"` that raises before any dbt task runs (and before the shared staging gate).
`odi2dbt validate` parses every DAG under `<dbt dir>/airflow/dags` and under `--airflow-dags-dir` (`ODI-VAL-003` on a syntax error).
It fails on a DAG with the guard, and on a DAG without the guard for a mapping whose models still hold `TODO(odi2dbt)` markers (`ODI-VAL-008`).
The shared staging DAG has no `Source:` header and no guard; it belongs to no mapping.
Resolve the blockers and run `convert` again; never delete the guard by hand.
