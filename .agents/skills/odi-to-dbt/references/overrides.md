# `overrides.yml` for odi2dbt

Read this when a diagnostic or a `review_blockers` entry asks for a reviewed decision, or when the user wants to rename, re-layer or re-materialize a proposed model.

`overrides.yml` records decisions that a person made.
The generator never guesses ODI semantics, so every ambiguity it reports is resolved here, where a reviewer can see it in a diff.

Pass the same file with `--overrides` to `ingest`, `propose`, `approve`, `convert`, and `validate`.
A file passed with `--overrides` must exist on every command, duplicate YAML keys and unknown top-level keys are rejected, and any override key that matches no known component, model, schema/folder, or variable fails closed so a typo can never be ignored without anyone noticing.
`odi2dbt approve --overrides overrides.yml` stamps `overrides_sha256` alongside `source_sha256`, `ir_sha256`, `plan_sha256` and the person's `approval_signature` into the proposal YAML (`status: APPROVED`); the signed approval request covers the overrides hash.
Proposal statuses follow one unified rule: `PROPOSED` is unreviewed (refused by `convert`), `MODIFIED` is edited after generation and pending re-approval (refused by `convert`, preserved by `propose` unless `--force`), and `APPROVED` is allowed by `convert` only when all three seal hashes match.
After you edit any entry in `overrides.yml` (including convert-time keys such as `lookup_tiebreakers`, `aggregate_overrides`, `var_defaults`, `refreshed_var_overrides`, and `cdc_watermark_overrides`), `convert` refuses the proposal with `ODI-GEN-010` until you re-propose if the plan changed and re-run `odi2dbt approve --overrides overrides.yml`.
If you add or change `var_defaults` to resolve unbound variables (`ODI-ING-002`), re-run `odi2dbt ingest --overrides overrides.yml` before `propose` so the IR picks up the defaults.

## Component Keys

Keys that name a component accept, from most to least specific:

1. `FOLDER/mapping/COMPONENT` or `FOLDER/mapping::COMPONENT` (use this when folders share a mapping and component name).
2. `mapping::COMPONENT` (required for `flow_control_acknowledged` when multiple mappings share the same component name).
3. The component name.
4. The target or source table name.

## Keys

| Key | Value | Resolves |
| :--- | :--- | :--- |
| `schema_overrides` | `{<ODI model or schema>: <dbt source name>}` | The `source()` name and the `stg_<source>__<table>` prefix. |
| `model_name_overrides` | `{<component key>: <model name>}` | A model name; use it to rename one of two mappings that write the same file (`ODI-GEN-008`). |
| `materialization_overrides` | `{<component key>: table \| view \| incremental \| incremental:append \| snapshot}` | The load strategy of a mart, and its `review_blockers` (`ODI-GEN-011`). Set it for every mart the proposal shows as `materialization: unresolved` (or edit `materialization` in the proposal and re-approve it as `MODIFIED`); deleting its review blocker alone does not decide it. |
| `unique_key_overrides` | `{<component key>: [COL, ...]}` | The merge key of an incremental mart or the key of a snapshot (`ODI-GEN-006`). |
| `lookup_tiebreakers` | `{<LOOKUP component>: "<ORDER BY list>"}` such as `"CUST.VER DESC, CUST.ID"` | Which row a LOOKUP keeps when several match (`ODI-GEN-004`). Oracle NULL ordering is kept. |
| `aggregate_overrides` | `{<AGGREGATE component>: {<ATTRIBUTE>: <ODI expression>}}` | The expression of an ungrouped attribute (`ODI-GEN-002`), for example `MAX(SRC.NAME)`. |
| `var_defaults` | `{<PROJECT.VAR or GLOBAL.VAR>: <value>}` | A missing static variable value (`ODI-ING-002`) and one value for a var two mappings disagree on (`ODI-GEN-012`). |
| `refreshed_var_overrides` | `{<PROJECT.VAR or GLOBAL.VAR>: <dbt_var_name>}` | Declares the runtime dbt var supplied for an ODI variable that carries a `SnpVar` refresh query (`ODI-GEN-007`), for example a var filled by an Airflow task before dbt runs. |
| `cdc_watermark_overrides` | `{<component key>: <column>}` or `{<component key>: {source_column: <col>, target_column: <col>}}` | Sets the reviewed journal watermark column for a JKM or `JOURNALIZED_DATA_ONLY` source so the incremental mart filters with `is_incremental()` instead of reading the full table (`ODI-GEN-006`). |
| `unmapped_column_overrides` | `{<component key>: {<COLUMN>: <ODI/SQL expression or NULL>}}` | Supplies an explicit default expression (or acknowledges `NULL` on a nullable column) for an unmapped target column (`ODI-GEN-009`). |
| `type_overrides` | `{<component key>: {<COLUMN>: <target SQL datatype>}}` | Sets the reviewed target SQL datatype for a lossy or unconstrained ODI column type such as `TIMESTAMP WITH TIME ZONE` or unconstrained `NUMBER` on fixed-scale targets (`ODI-GEN-007`). |
| `scd2_targets` | `{<component key>: {<role>: <column>, ...}}` | The role of every column of an SCD Type 2 target, so that a dbt snapshot keeps its history (`ODI-GEN-003`). |
| `snapshot_schema` | A schema name, or `"{{ target.schema }}"` | The schema that holds the dbt snapshots of SCD Type 2 tables; on Oracle it is a user that must already exist, with quota and grants for the dbt user. `"{{ target.schema }}"` keeps them next to the other models, so no extra user is needed. Default: `snapshots_<folder>`. |
| `flow_control_acknowledged` | `[<mapping>::<component>, ...]` (or `[<component>, ...]` when unique across the corpus) | Accepts that CKM `FLOW_CONTROL` rows (sent to `E$` tables in ODI) are not filtered in dbt; bare names matching multiple mappings are rejected. |
| `run_id_var` | `<dbt_var_name>` (matching `[A-Za-z_][A-Za-z0-9_]*`) | Opt-in dbt var name carrying a numeric run id for `odiRef.getSession("SESS_NO")` (`ODI-GEN-007`). When omitted, `SESS_NO` stays `'{{ invocation_id }}'` and numeric uses fail closed. |

### Numeric Run ID (`run_id_var`)

ODI's `odiRef.getSession("SESS_NO")` is a repository-assigned integer session number, whereas dbt's `invocation_id` is a UUID string.
By default, `odi2dbt` lowers `<%=odiRef.getSession("SESS_NO")%>` to `'{{ invocation_id }}'` and blocks every numeric use with `ODI-GEN-007` on all dialects so a UUID is never cast to a number.

When you explicitly set `run_id_var` in `overrides.yml` (for example `run_id_var: odi_sess_no`):

- `<%=odiRef.getSession("SESS_NO")%>` lowers to `CAST({{ var('<run_id_var>') }} AS NUMBER(19))` on Oracle (or `CAST({{ var('<run_id_var>') }} AS BIGINT)` on DuckDB/Postgres/standard targets, `INT64` on BigQuery) without blocking or `TODO(odi2dbt)`.
- The generated Airflow/Cosmos DAG (`cosmos_emitter.py`) passes a numeric run id into `ProjectConfig(dbt_vars={...})`, preferring `dag_run.conf.get('<run_id_var>')` when supplied by Control-M or a caller, then Airflow's monotonic metadata DB integer `dag_run.id`, and finally `logical_date.timestamp() | int` for unpersisted test runs.
- `dbt_project.yml` registers `<run_id_var>: 0` so offline `validate` and `dbt compile` pass without extra dbt vars.

Trade-offs to review before enabling `run_id_var`:

- The value comes from Airflow (or `dag_run.conf`), not from the ODI work repository `SNP_SESSION` sequence, so session numbers will differ from legacy ODI runs during dual-run parity reconciliation (exclude audit session-id columns or supply a fixed value in `dag_run.conf` or `dbt run --vars` when reconciling).
- If `dag_run.id` is unavailable (for example `airflow tasks test`), the `logical_date` epoch-second fallback is not unique across same-second runs and exceeds 32-bit `INTEGER` after 2038; pass an explicit sequence/order id in `dag_run.conf` when strict 32-bit uniqueness or cross-environment monotonicity is required.
- Running `dbt run` manually outside Airflow without `dbt run --vars '{"<run_id_var>": <integer>}'` falls back to the `0` entry in `dbt_project.yml`; always pass dbt vars on manual runs (or remove the default after validation if you prefer bare CLI runs to fail closed).

### SCD Type 2 Targets (`scd2_targets`)

A target loaded by the ODI Slowly Changing Dimension IKM is blocked (`ODI-GEN-003`) until you record it.
The message lists the roles that the ODI model declares; an entry that contradicts them stops `propose` and `convert`.
Give every column of the target one role:

```yaml
scd2_targets:
  DIM_CUSTOMER:
    natural_key: [SRC_CUST_ID]
    tracked: [CUST_CITY, CUST_REGION]
    valid_from: EFF_DT
    valid_to: END_DT
    open_end: 2400-01-01
    current_flag: CURRENT_RECORD
    current_flag_values: ["1", "0"]
    surrogate_key: CUST_DIM_ID
```

- A new version starts when a `tracked` column changes.
- `open_end` is the end date of current rows; leave it out when it is `NULL`. `current_flag_values` is `[<current>, <expired>]`. Take both from the legacy table, not from this example.
- Leave out `current_flag` or `surrogate_key` when the table has none.

`convert` then writes three nodes: `<target>__scd2_input` (the current rows, with the natural key and the tracked columns), the snapshot `snp_<target>`, and the view `<target>` with the legacy column names and order.

Check these points with the user, because the result differs from the ODI load (`ODI-GEN-015`):

- Versions start and end at the time of the dbt snapshot run, not at a date from the source.
- History starts empty. Load the legacy history into the snapshot table before the first run.
- The snapshot table is in the schema that `snapshot_schema` names.
- The surrogate key becomes the snapshot's text id (`dbt_scd_id`). Fact tables that store the old key must be rebuilt on the new one.
- A column that ODI overwrites in place has no role. In `tracked` it adds versions the legacy table did not have; the alternative is to leave the target blocked.
- Tests for checks on the date, flag and surrogate key columns are not generated.

### Refreshed ODI Variables

An ODI variable with a `SnpVar` refresh query computes its value at run time rather than using a static constant.
Setting `var_defaults` alone does not unblock a mapping that references a refreshed variable, because freezing it to a static value in `dbt_project.yml` changes query semantics.
Add the variable to `refreshed_var_overrides` with the dbt var identifier (`[A-Za-z_][A-Za-z0-9_]*`) that your orchestrator supplies at run time.
Prefer a dedicated runtime dbt var name when the `SnpVar` also carried a static default so the model cannot silently fall back to that stale default.

### Journalized (CDC) Source Watermarks

An ODI source with a JKM or `JOURNALIZED_DATA_ONLY=true` reads only changed rows in ODI.
Without a reviewed watermark column, `propose` adds a `review_blockers` entry and `convert` blocks the mapping with `ODI-GEN-006` (`PARTIAL`) so an append load cannot duplicate rows and a merge load cannot silently reprocess the entire table.
Add the source component key to `cdc_watermark_overrides` naming a monotonic journal column (such as `JRN_DATE` or `CDC_LSN`) present on the CDC source and carried onto the incremental target model.
When the target stores that watermark under a different column name and it is not a direct pass-through expression, pass `{source_column: <src_col>, target_column: <tgt_col>}`.
The target model must be materialized as `incremental` (use `materialization_overrides` if needed); non-incremental targets and snapshots remain blocked because dbt does not run `is_incremental()` predicates on them.

## Example

```yaml
schema_overrides:
  SALES_DW_MODEL: sales
model_name_overrides:
  SALES/LOAD_CUSTOMERS/TGT_CUSTOMER: dim_customer
materialization_overrides:
  TGT_CUSTOMER: incremental
unique_key_overrides:
  TGT_CUSTOMER: [CUSTOMER_ID]
lookup_tiebreakers:
  LKP_CUST_VERSION: "CUST.VER DESC, CUST.ID"
aggregate_overrides:
  AGG_SALES:
    REGION_NAME: "MAX(REG.NAME)"
var_defaults:
  SALES.LOAD_DATE: "2026-01-01"
refreshed_var_overrides:
  SALES.CUTOFF_DATE: runtime_cutoff_date
cdc_watermark_overrides:
  SALES/LOAD_ORDERS/SRC_ORDERS: JRN_DATE
  SRC_EVENTS:
    source_column: JRN_DATE
    target_column: LOADED_AT
unmapped_column_overrides:
  TGT_ORDERS:
    CREATED_AT: "CURRENT_TIMESTAMP"
    LEGACY_NOTE: "NULL"
type_overrides:
  TGT_ORDERS:
    AMOUNT: "decimal(38, 10)"
    EVENT_TS: "timestamptz"
flow_control_acknowledged: [TGT_ORDERS]
run_id_var: odi_sess_no
```

Each entry is a business decision.
Ask the user for the value, and do not invent one to make a diagnostic go away.
