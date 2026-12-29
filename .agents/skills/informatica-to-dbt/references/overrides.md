# `overrides.yml` for inf2dbt

Read this when a diagnostic asks for a reviewed decision, or when the user wants to rename, re-layer or re-materialize a proposed model.

`overrides.yml` records decisions that a person made, where a reviewer can see them in a diff.
Pass it with `--overrides` to `propose`, `approve`, and `convert`.
An unknown key, duplicate YAML key, unknown layer or materialization value, or override key that matches no model, folder, DBDNAME, `<FOLDER>/<mapping>`, transformation, or input port in the corpus is an error, so a typo can never be ignored without anyone noticing.
After you change the file, run `propose` again (pass `--force` to replace an already-reviewed proposal and reset it to `PROPOSED`) and run `inf2dbt approve --proposal <path> --overrides overrides.yml`, which stops with `SIGNATURE_REQUIRED` until the user signs the approval request (see `SKILL.md`).

## Proposal Approval Rule

`inf2dbt` enforces a three-state approval lifecycle sealed against source XML, IR, proposal plan, and `overrides.yml`, and signed by a person:

- `PROPOSED`: unreviewed; refused by `convert` (`INF-GEN-007`).
- `MODIFIED`: edited after generation, pending re-approval; refused by `convert` (`INF-GEN-007`).
  `inf2dbt approve --status MODIFIED` records `MODIFIED` without a seal.
- `APPROVED`: sealed with `source_sha256`, `ir_sha256`, `plan_sha256`, and `overrides_sha256` by `inf2dbt approve`, with the reviewer's SSH signature in `approval_signature`.
  `convert` allows it only when all four hashes match and the signature verifies against the operator's `allowed_signers` (see `references/airgap-deployment.md`).

Any edit to the PowerCenter export, the IR files, the proposal YAML plan, or `overrides.yml` invalidates the seal and causes `convert` to refuse (`INF-GEN-007`) until re-proposed and re-approved.
Recomputing the hashes by hand does not help: the signature covers them.

## Keys

| Key | Value | Resolves |
| :--- | :--- | :--- |
| `schema_mappings` | `{<DBDNAME or folder name>: <name>}` | The source-system name of staging models and the domain folder of models. |
| `model_name_overrides` | `{<proposed model name>: <new name>}` | A model name. |
| `layer_overrides` | `{<model name>: staging \| intermediate \| marts \| snapshots \| macros}` | The layer and folder of a model. |
| `materialization_overrides` | `{<model name>: view \| ephemeral \| table \| incremental \| snapshot}` | The dbt materialization of a model. |
| `datatype_overrides` | `{<Informatica datatype>: <target SQL type>}` | The target type for an Informatica datatype, for example `{"xmltype": "text"}`. A datatype with no built-in mapping is blocked (`INF-GEN-006`) until you set one here. |
| `session_variants` | `{"<FOLDER>/<mapping>": <session name>}` | Which session's overrides apply when one mapping runs in several sessions with conflicting settings (`INF-ANA-002`, `INF-GEN-023`). |
| `row_order` | `{"<FOLDER>/<mapping>/<transformation>": [<input port> [asc \| desc], ...]}` | The order in which PowerCenter fed rows to an Expression or Aggregator (`INF-GEN-006`). See below. |
| `sequences` | `{"<FOLDER>/<mapping>/<Sequence Generator>": {next_value: <number>}}` | The number a Sequence Generator gives next, so that the model can continue from its target table (`INF-GEN-006`). See below. |
| `fixed_width_sources` | `["<FOLDER>/<source>", ...]` | Fixed-width or COBOL source files that Oracle reads as text, so that dbt keeps the mapping logic instead of offloading it (`INF-ANA-003`). See below. |
| `scd2_targets` | `{"<FOLDER>/<mapping>/<target instance>": {<role>: <column>, ...} \| false}` | The role of every column of an SCD Type 2 history table, so that a dbt snapshot keeps its history. `false` records that the target is not a history table. |
| `snapshot_schema` | A schema name, or `"{{ target.schema }}"` | The schema that holds the dbt snapshots of SCD Type 2 tables; on Oracle it is a user that must already exist, with quota and grants for the dbt user. `"{{ target.schema }}"` keeps them next to the other models, so no extra user is needed. Default: `snapshots`. |
| `run_id_var` | `<dbt_var_name>` (matching `[A-Za-z_][A-Za-z0-9_]*`) | Opt-in dbt var name carrying a numeric run id for `$PMWorkflowRunId` (`INF-GEN-006`). When omitted, `$PMWorkflowRunId` stays `'{{ invocation_id }}'` and numeric uses fail closed. |
| `session_timezone` | An IANA time zone name, for example `Europe/Istanbul` | The time zone of the PowerCenter node, which `SESSSTARTTIME` uses. Without it, `SESSSTARTTIME` blocks (`INF-GEN-006`). |
| `command_overrides` | `{"<FOLDER>/<workflow>/<task instance>": <shell command>}` | The reviewed replacement for a PowerCenter Command task (`INF-DAG-007`). Without an entry, the DAG task fails closed. |

Parameter and variable values come from `--params` files at ingest, not from `overrides.yml`.

### Numeric Run ID (`run_id_var`)

PowerCenter's `$PMWorkflowRunId` is a repository-assigned integer, whereas dbt's `invocation_id` is a UUID string.
By default, `inf2dbt` lowers `$PMWorkflowRunId` to `'{{ invocation_id }}'` and blocks every numeric use with `INF-GEN-006` so a UUID is never cast to a number.

When you explicitly set `run_id_var` in `overrides.yml` (for example `run_id_var: workflow_run_id`):

- `$PMWorkflowRunId` lowers to `CAST({{ var('<run_id_var>') }} AS BIGINT)` (or `CAST({{ var('<run_id_var>') }} AS NUMBER(19))` on Oracle) without blocking or `TODO(inf2dbt)`.
- The generated Airflow/Cosmos DAG (`cosmos_emitter.py`) passes a numeric run id into `ProjectConfig(dbt_vars={...})`, preferring `dag_run.conf.get('<run_id_var>')` when supplied by Control-M or a caller, then Airflow's monotonic metadata DB integer `dag_run.id`, and finally `logical_date.timestamp() | int` for unpersisted test runs.
- `dbt_project.yml` registers `<run_id_var>: 0` so offline `validate` and `dbt compile` pass without extra dbt vars.

Trade-offs to review before enabling `run_id_var`:

- The value comes from Airflow (or `dag_run.conf`), not from the PowerCenter repository sequence, so run id values will differ from legacy PowerCenter runs during dual-run parity reconciliation (exclude audit run-id columns or supply a fixed value in `dag_run.conf` or `dbt run --vars` when reconciling).
- If `dag_run.id` is unavailable (for example `airflow tasks test`), the `logical_date` epoch-second fallback is not unique across same-second runs and exceeds 32-bit `INTEGER` after 2038; pass an explicit sequence/order id in `dag_run.conf` when strict 32-bit uniqueness or cross-environment monotonicity is required.
- Running `dbt run` manually outside Airflow without `dbt run --vars '{"<run_id_var>": <integer>}'` falls back to the `0` entry in `dbt_project.yml`; always pass dbt vars on manual runs (or remove the default after validation if you prefer bare CLI runs to fail closed).

### Command Tasks (`command_overrides`)

A PowerCenter Command task ran OS commands on the Informatica host.
The generated DAG never runs those legacy commands: the task fails closed (`INF-DAG-007`) and the workflow's offload manifest lists it as `pending_review`.
The proposal review document lists every Command task with its legacy commands, scrubbed of passwords, tokens and DSN credentials, and the `command_overrides` key to use.

To run a replacement on Airflow, a reviewer writes it under that key, then you run `propose` again and the reviewer approves:

- Airflow runs the command verbatim on the worker, with `bash`, through an operator that renders no Jinja, so text such as `{{ conn.x.password }}` stays literal.
- The command runs on the Airflow worker, not on the Informatica host: replace host paths, `pmcmd` calls and scripts with their Airflow-side equivalents.
- Do not put secrets in the command; read them on the worker from the site's secret store.
- A key that matches no Command task in the corpus fails `propose` and `convert`.

### Row Order (`row_order`)

Some PowerCenter logic depends on the order in which rows arrive, and SQL rows have no order.
Without an entry, such a port is blocked (`INF-GEN-006`).
An entry names the input ports of the transformation that give the legacy order, for example the ports of the upstream Sorter plus a unique row key.
With it, these convert for Oracle (and DuckDB):

- Aggregator ports that are neither grouped nor aggregated, which return the last row of each group, and `FIRST()` / `LAST()`.
- Expression variables that read a variable declared below them (the value from the previous row).
- Expression variables whose `IIF`/`DECODE` branches set the variable, keep it, or add to it: counters, running totals, values carried forward, and rows pivoted into columns.

Any other use of a previous value, such as text appended row by row, stays blocked with the reason.

Before you record an order:

- Make the ports unique per input row. The tool cannot check this, so it adds a warning (`INF-GEN-024`); with ties the result can change between runs.
- Use the order of the legacy run. It comes from a Sorter, or from `ORDER BY` in a Source Qualifier override. If neither exists, the legacy result was not repeatable either: ask the user which row should win.
- `NULL` sorts as the highest value, like a Sorter with its default setting. Text sorts by the database's collation, which can differ from the session sort order.
- A session with several pipeline partitions kept separate variable values per partition. The converted model uses one sequence over all rows.

A mapping with a `row_order`, `sequences` or `scd2_targets` entry is always converted by the deterministic engine, never by the LLM engine.

### Fixed-Width Sources (`fixed_width_sources`)

A mapping that reads a fixed-width file is offloaded as a whole (`OFFLOAD_ETL`), even when only its source is a file.
List the source here to split it:

- `convert --target-dialect oracle` writes `landing/<source system>__<file>.sql`, an Oracle external table that holds every field as text at the position given in the export.
  A person runs it once in SQL*Plus, which asks for the directory object and the file name.
- The first step of the dbt model decodes the fields like the PowerCenter file reader: the null character, trailing blanks, implied decimals, and separate or overpunched signs.
- The rest of the mapping converts as usual and can still be blocked for other reasons.

Check these points before you list a source:

- A number that does not match its picture becomes `NULL`, with a warning (`INF-GEN-025`). Files with several record types need this, because the same bytes hold other data in the other record types.
- An external table reads the file at query time. The file must be complete before the dbt run starts and must not change during it.
- When the legacy session read a list of files from a command, the DDL quotes that command. The table then needs the same files in the same order.
- The name of the schema is the source's DBDNAME. Set `schema_mappings` to land all files in one schema.

`propose` and `convert` stop with the reason when a listed source has `OCCURS`, packed or binary fields, an unknown code page, or is read together with another source.
A mapping that also writes a fixed-width file stays offloaded.

### Sequence Generators (`sequences`)

PowerCenter keeps the next number of a sequence in its repository, where dbt cannot read or write it.
With an entry, the model continues from the numbers that its own target table already holds:

```yaml
sequences:
  "HR/m_load_dim/SEQTRANS": {next_value: 180667}
row_order:
  "HR/m_load_dim/exp_final": [EMP_ID]
```

- `next_value` is the Current Value in the PowerCenter repository at cutover. The value in the export can be old, so ask for the live one.
- Each run starts at `next_value` or one step after the highest number in the target, whichever is higher.
- `row_order` says which row gets which number. Use the key of the transformation that reads `NEXTVAL`. When `NEXTVAL` goes straight to a target, use the key of the target instance and its column names.
- A sequence with `Reset = YES` starts every run at `next_value` and does not read the target.

Check these points with the user (`INF-GEN-031`):

- The numbers are unique, but they can differ from PowerCenter's, which also skips numbers for rows it drops later and between runs.
- Load the existing rows into the dbt table before the first run.
- If the rows with the highest numbers are deleted from the target, a later run gives those numbers again.
- The model does not check the sequence's End Value.

These stay blocked: a shared or reusable sequence, `Cycle = YES`, a negative step, `CURRVAL`, a sequence that feeds several transformations or targets, a target that is rebuilt on every run, and a number that no numeric target column stores unchanged.

### SCD Type 2 Tables (`scd2_targets`)

A target that looks like a history table is blocked (`INF-GEN-006`) until you record it.
Use the key of the target instance that inserts rows for new keys, and give every column of the table one role:

- `natural_key` and `tracked`: lists. A new version starts when a tracked column changes.
- `valid_from` and `valid_to`. `open_end` is the end date of current rows, such as `2400-01-01`; leave it out when it is `NULL`.
- `current_flag` with `current_flag_values: [<current>, <expired>]`, if the table has a flag.
- `surrogate_key`, if the table has one.
- `replaced_instances`: the other target instances that load the same table, for example the ones that close old rows. Their logic is dropped, because the snapshot does that work.

`convert` then writes three nodes: `<table>__scd2_input` (the rows the mapping inserts into an empty table), the snapshot `snp_<table>`, and the view `<table>` with the legacy column names and order.

Check these points with the user, because the result differs from the legacy load (`INF-GEN-026`):

- Versions start and end at the time of the dbt snapshot run, not at a date from the source.
- History starts empty. Load the legacy history into the snapshot table before the first run.
- The snapshot table is in the schema that `snapshot_schema` names.
- The surrogate key becomes the snapshot's text id (`dbt_scd_id`). Fact tables that store the old key must be rebuilt on the new one.
- The input uses the logic for new keys. If the mapping calculates a changed row differently, do not record the target.
- A column that the legacy load overwrites in place has no role. In `tracked` it adds versions the legacy table did not have; the alternative is to leave the target blocked.

`propose` and `convert` stop with the reason when a column has no role, when `replaced_instances` is incomplete, or when dropped logic has side effects such as Post SQL.

## Example

```yaml
schema_mappings:
  HR_SRC_DB: hr
model_name_overrides:
  fct_employees_load: fct_employees
materialization_overrides:
  fct_employees: incremental
session_variants:
  "HR/m_employees_load": s_m_employees_load_daily
row_order:
  "HR/m_employees_load/agg_latest_salary": ["EFFECTIVE_DT", "SALARY_ID"]
fixed_width_sources:
  - HR/EMPLOYEE_EXTRACT
scd2_targets:
  "HR/m_dim_employee/DIM_EMPLOYEE_INSERT":
    natural_key: [EMPLOYEE_ID]
    tracked: [DEPARTMENT_ID, SALARY]
    valid_from: EFF_START_DATE
    valid_to: EFF_END_DATE
    current_flag: CURRENT_FLAG
    current_flag_values: ["Y", "N"]
    surrogate_key: EMPLOYEE_KEY
    replaced_instances: [DIM_EMPLOYEE_CLOSE]
run_id_var: workflow_run_id
session_timezone: Europe/Istanbul
command_overrides:
  "HR/wf_employees_load/cmd_archive_files": "/opt/airflow/scripts/archive_hr_files.sh"
```

Each entry is a business decision.
Ask the user for the value, and do not invent one to make a diagnostic go away.
