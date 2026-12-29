# 03 - dbt Hierarchy Proposal, Transformation Mapping, and Airflow/Cosmos Codegen

This document is the single source of truth for E-vs-T decoupling, automated dbt model hierarchy suggestion and creation, Informatica-to-`dbt-core v1` transformation lowering, and corporate OSS Apache Airflow (`astronomer-cosmos`) DAG generation.
All generated target models obey the Strict Schema-Freeze Rule defined in [01-end-to-end-architecture.md](./01-end-to-end-architecture.md#core-architectural-invariants).

## Decoupling Extraction ("E") from Transformation ("T")

`dbt-core v1` transforms data already landed inside the domestic analytical platform; it does not replace PowerCenter's upstream extractors or binary file parsers.
Before proposing dbt models for a workflow, classify every `<SOURCE>` and non-SQL task:
- **Heterogeneous relational sources (Oracle, Teradata, PostgreSQL, SQL Server, DB2):** Land raw tables into bronze schemas via self-hosted **Airbyte**, Python-native **dlt**, or log-based CDC, then register them in dbt `_sources.yml`.
- **Fixed-width flat files, binary CDR mediation, XML/Application Source Qualifiers, and procedural middleware:** Emit an `OFFLOAD_ETL` manifest targeting **Apache Hop** or Spark ingestion jobs rather than forcing positional parsing into SQL.
  When only the source is fixed-width, a reviewer can list it in `overrides.yml` `fixed_width_sources`. `analyze/fixed_width.py` then lets an Oracle external table do the positional read and dbt keep the logic.

## Automated dbt Model Hierarchy Suggester (`propose`)

Before writing `.sql` or `.yml` files, the skill inspects the normalized `WorkflowIR` and `MappingIR` graphs to **suggest** a clean, layered dbt model hierarchy (`HierarchyProposal`) for engineer review and approval.

### Hierarchy Derivation Rules

| Informatica Pattern Detected in IR | Proposed dbt Layer & Naming | Default Materialization | Rationale |
| :--- | :--- | :--- | :--- |
| `<SOURCE>` table (grouped by `DBDNAME` / schema) | `models/staging/<src>/_<src>__sources.yml` + `stg_<src>__<table>.sql` | `view` | Deduplicates repeated Source Qualifiers across mappings into one clean staging entry point per source table. |
| Single-target linear mapping (`SQ -> Exp/Filter -> Target`) | `stg_<src>__<table>` -> `models/marts/<domain>/<target>.sql` | `table` (or `incremental`) | Avoids unnecessary intermediate boilerplate when no fan-out or heavy joins exist. |
| Multi-target fan-out (for example `Exp` or `Router` feeding 2+ `<TARGET>` nodes) | Shared `models/intermediate/<domain>/int_<mapping>__base.sql` feeding one mart per `<TARGET>` | `ephemeral` or `view` | Prevents recomputing shared upstream transformations across sibling target models. |
| Complex multi-join / multi-lookup pipeline (`HIGH` complexity or >= 20 nodes) | `int_<mapping>__<logical_stage>.sql` split at `Joiner`, `Aggregator`, or `Union` boundaries | `view` or `ephemeral` | Keeps each SQL model readable, testable, and within `Recce`/human review cognitive limits. |
| Reusable `MAPPLET` used in 2+ mappings | `models/intermediate/shared/int_mplt_<name>.sql` (tabular) or `macros/mapplets/<name>.sql` (expression-only) | `ephemeral` or Jinja macro | Preserves DRY reuse across workflows without duplicating business rules. |
| SCD Type 2 fingerprint (Target Lookup + `Update Strategy` + effective dates / current flag) | Blocked (`INF-GEN-006`) with a draft `snapshots/snp_<target>.sql` until a reviewer records the table in `overrides.yml` `scd2_targets`. Then `analyze/scd2.py` rewrites the mapping before planning and conversion, and three nodes are written: `<target>__scd2_input` (the rows the mapping inserts into an empty target), `snapshots/snp_<target>.sql`, and the view `<target>` in the legacy layout |
| `WORKFLOW` grouping multiple `SESSION` mappings | `selectors.yml` (`wf_<workflow_name>`) + Airflow `DbtDag` / `DbtTaskGroup` | Airflow DAG | Preserves domain run boundaries and execution order cleanly in corporate Airflow. |

### Interactive Suggest-Then-Create Workflow
1. Running `inf2dbt propose` renders the proposed directory tree, materializations, upstream `ref()`/`source()` edges, and offload tasks as compact TOON (or Markdown tree) and writes `.inf2dbt/proposals/<workflow>.yml`.
2. The engineer or Antigravity agent reviews the hierarchy, optionally overrides layer placement, model names, or materializations in `overrides.yml`, and approves the proposal.
3. Running `inf2dbt convert` materializes the exact approved hierarchy into the target `dbt-core v1` project and Airflow DAG directory.

## Informatica-to-`dbt-core v1` Transformation Matrix

### Tier 1 - Direct Deterministic SQL Lowering

| Informatica Transformation | Target `dbt-core v1` / SQL Pattern | Implementation Rules |
| :--- | :--- | :--- |
| **Source Definition** | `{{ source('src', 'table') }}` | Register database, schema, and `<SOURCEFIELD>` datatypes in `_sources.yml`. |
| **Source Qualifier** | `SELECT ... FROM {{ source(...) }} WHERE ...` | If `Sql Query` override exists, transpile via `sqlglot` from source `DATABASETYPE` to target dialect; otherwise apply `Source Filter`, `User Defined Join`, and `Select Distinct`. |
| **Expression** | Projection CTE (`SELECT ..., <expr> AS col`) | Evaluate `LOCAL VARIABLE` (`V`) ports sequentially top-to-bottom; inline simple expressions or stack CTEs when `v2` depends on `v1`. |
| **Filter** | `WHERE <condition>` | Preserve Informatica NULL drop semantics (NULL evaluates as FALSE). |
| **Router** | Fan-out CTEs or downstream models | Emit one branch per group predicate; synthesize `DEFAULT1` as `WHERE NOT (COALESCE(c1, FALSE) OR COALESCE(c2, FALSE) ...)`. |
| **Joiner** | `INNER` / `LEFT` / `RIGHT` / `FULL OUTER JOIN` | Honor Master/Detail polarity: `Master Outer Join` keeps all **Detail** rows (`Detail LEFT JOIN Master`); `Detail Outer Join` keeps all **Master** rows (`Master LEFT JOIN Detail`). |
| **Connected Lookup** | `LEFT JOIN` with deterministic deduplication | For `Use First Value` / `Use Last Value`, deduplicate with `ROW_NUMBER() OVER (PARTITION BY keys ORDER BY ...) = 1` before joining; `Use All Values` uses plain `LEFT JOIN`. For **`Use Any Value`**, never emit an arbitrary `ROW_NUMBER() = 1` without a tie-breaker (row-drift hazard `SSC-FDM-INF0070`); emit diagnostic `INF-GEN-004` in `assess` and `convert`, naming the tie-break columns, for SME sign-off. Apply a `Lookup Source Filter` (mapping or session level) as a `WHERE` on the lookup source CTE; block a filter with `?port?` references, a filter that cannot be transpiled, or a filter together with a `Lookup Sql Override` (`INF-GEN-006`). |
| **Aggregator** | `SELECT ..., AGG(...) GROUP BY ...` | Map `EXPRESSIONTYPE = 'GROUPBY'` ports; lower conditional aggregates (`SUM(amt, flag = 'Y')` -> `SUM(CASE WHEN flag = 'Y' THEN amt END)`). Flag non-grouped pass-through ports with `INF-GEN-002` and require explicit `ANY_VALUE`/`LAST_VALUE` confirmation. Without group-by ports, add `HAVING COUNT(*) > 0`, because PowerCenter outputs no row for empty input. |
| **Sorter** | `SELECT DISTINCT` (if `Distinct = YES`) | Drop redundant mid-pipeline `ORDER BY`; carry sort keys into downstream window functions (`RANK`, `LAG`, `LEAD`). |
| **Rank** | Window ranking CTE (`RANK()` / `ROW_NUMBER()`) | Use `QUALIFY` where supported or wrap in a filter CTE for dialects without `QUALIFY` (such as Oracle/PostgreSQL). |
| **Union** | `UNION ALL` | Align column positions and explicit `CAST()` types across all input groups. |
| **Sequence Generator** | `ROW_NUMBER()` after the highest number in `{{ this }}`, from the reviewed `overrides.yml` `sequences` entry | `convert/sequences.py` accepts one receiver, one target and a numeric target column that stores the number unchanged (`INF-GEN-031`). Shared, reusable or cycling sequences stay blocked: use a hash surrogate key or a shared DB sequence (`INF-GEN-005`). |

### Transformation Attribute Accounting

Every `TABLEATTRIBUTE` of a Source Qualifier, Filter, Expression, Router, Joiner, Aggregator, Sorter, Rank, Lookup, or Update Strategy, after session-level overrides are merged, must be read by the converter or listed as safe to ignore, with its default, in `inf2dbt/ingest/attribute_accounting.py`.
Any other attribute with a non-empty value, and any listed attribute set to a value that is not known to be safe, blocks the mapping with `INF-GEN-006`.
The table is the single place to review what the converter ignores.

### Tier 2 - Stateful, Incremental, and Complex Patterns (Hybrid LLM Refinement)

| Informatica Transformation | Target `dbt-core v1` Pattern | Key Considerations |
| :--- | :--- | :--- |
| **Update Strategy** | `materialized='incremental'` + `merge` / `delete+insert` | In a data-driven session, trace the flag expression through the dataflow (`DD_*` constants, `0` to `3`, `IIF`, `DECODE` with a default, Expression ports, connectors, Router groups); block a flag that cannot be traced (`INF-GEN-006`). Map `DD_INSERT`/`DD_UPDATE` to incremental `merge` on `unique_key`; map `DD_DELETE` to soft-delete flags, tombstone models, or `post_hook` deletes; route `DD_REJECT` to quarantine models or singular dbt tests. |
| **Insert-only load on a keyed target** | `materialized='incremental'`, `incremental_strategy='append'` + `not exists` anti-join | "Treat source rows as Insert" with a target `PRIMARY KEY` and `Truncate target table option = NO` appends only rows whose key is not in `{{ this }}`. PowerCenter rejects a duplicate-key insert and keeps the existing row, so this is never a `merge`. The first run needs a backfill of the existing table. |
| **Pre SQL that truncates the target itself** | `materialized='table'` | `own_table_truncate` in `ingest/session_overrides.py` accepts one `TRUNCATE TABLE` of the target's own table and nothing else (`INF-GEN-027`); every other Pre SQL blocks. |
| **Blocked Expression port that a model does not use** | `NULL` in that port | `convert/unused_ports.py` walks back from the model's columns and row-shaping ports, so a blocked port stops only the models that use it (`INF-GEN-029`). |
| **Dynamic Lookup** | Intra-batch deduplication + incremental `merge` / `snapshot` | Replace mutable row-by-row cache (`NewLookupRow = 0/1/2`) with `ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY event_ts DESC) = 1` followed by incremental `merge`. |
| **Unconnected Lookup (`:LKP.*`)** | Hoisted `LEFT JOIN` CTE | `convert/unconnected_lookups.py` finds the calls of an Expression; the argument columns and the join come before the row-state CTEs, so a variable that keeps the result reads a plain column. A Lookup on the model's own target reads the `own_rows_before_run` CTE over `{{ this }}` (`INF-GEN-030`). |
| **Stateful `LOCAL VARIABLE` ports** | Window functions (`LAG`, `LEAD`, running `SUM() OVER`) | Detect prior-row variable references (`v_prev` assigned after `v_curr`). When a reviewer recorded the input order in `overrides.yml` `row_order`, the deterministic engine writes the window functions (`convert/row_state.py`) and blocks shapes it cannot prove. Otherwise route to the hybrid LLM engine with `refactor_stateful_vars.yml` prompt and upstream Sorter keys. |
| **Normalizer** | `UNPIVOT`, `LATERAL`, or `UNION ALL` | Lower fixed-occurrence `OCCURS > 1` groups into dialect-native SQL via `sqlglot`. |

### Tier 3 - Unsupported / Non-SQL Constructs (Fail-Loud Offload or Escalation)

- **Fixed-Width Flat Files, Binary CDR Mediation, XML/Application Source Qualifiers** -> Emit `OFFLOAD_ETL` manifest for **Apache Hop** or Spark ingestion (`INF-ANA-003`).
- **Java Transformation** -> Route to **Apache Hop**, warehouse UDF, or dbt Python model (where supported on Spark); only translate pure string/math logic to SQL via the hybrid LLM engine with parity tests (`INF-GEN-001`).
- **Custom Transformation (C/C++) / Stored Procedure with Side Effects** -> Emit documented `-- TODO(inf2dbt)` stub and architectural escalation report (`INF-GEN-001`).
- **Transaction Control** -> Flag as batch-atomic redesign (dbt models commit at table/batch granularity rather than row-count intervals).

## Informatica Expression Translation Pipeline

1. **Deterministic AST Normalization (`expr_translator.py`):**
   Lower Informatica functions into canonical `sqlglot` AST nodes:
   - `IIF(c, a, b)` -> `CASE WHEN c THEN a ELSE b END`
   - `DECODE(TRUE, c1, r1, c2, r2, d)` -> searched `CASE WHEN c1 THEN r1 WHEN c2 THEN r2 ELSE d END`
   - `ISNULL(x)` -> `(x IS NULL)`; `IIF(ISNULL(x), y, x)` -> `COALESCE(x, y)`
   - `SYSDATE` -> `CURRENT_TIMESTAMP()`; `SESSSTARTTIME` -> `run_started_at` in the `session_timezone` of `overrides.yml` (blocked without it)
   - Oracle only (`empty_strings.py`): tests that depend on `''` or NULL are rewritten before the lowering, because Oracle stores `''` as NULL. `ValueInfo.may_be_empty` carries the risk from port to port, and a test on such a column blocks.
   - Oracle only: truth values become `1` / `0` and numeric conditions `n <> 0`, because 19c has no BOOLEAN
   - `DATE_DIFF`, `ADD_TO_DATE`, `TO_DATE`, `REPLACECHR`, `REG_MATCH`, `IS_SPACES` -> dialect-native `sqlglot` expressions or reusable `macros/infa_compat/` Jinja macros.
   - `TO_INTEGER` / `TO_BIGINT` honour the truncate-or-round flag on an exact decimal; `TO_CHAR` without a format, `||`, `CONCAT` and string functions turn numbers into plain decimal text and dates into the session date format, and block when the value's datatype is unknown (see `references/expression-functions.md`).
   - Ignore PowerCenter's boilerplate `DEFAULTVALUE="ERROR('transformation error')"` on output ports unless explicitly invoked inside an active `EXPRESSION`.
   - `ERROR(...)` as the whole default of a connected input port becomes a `where <port> is not null` step (`INF-GEN-028`) on Expression, Filter, Router, Sorter and Update Strategy; elsewhere it blocks.
2. **Target Dialect Emission:**
   Render via `expr.sql(dialect=target_dialect, pretty=True)` and escalate any `sqlglot` `ParseError`/`TokenError`/`UnsupportedError` to the hybrid LLM engine with diagnostic `INF-PRS-001` / `INF-PRS-002`.
3. **Escape Export Text for dbt (#76, #77):**
   The generated SQL holds export literals, identifiers and SQL overrides, which dbt would render as Jinja.
   `escape_with_placeholders` runs `escaping.jinja_text` on each stretch of SQL between generator placeholders, then splices in the generator's own Jinja (`{{ var('...') }}`, `{{ invocation_id }}`); `$PM*` values known at conversion time are escaped the same way.
   TODO comments with export names use `escaping.sql_comment`, CTE comments are written by the `sql_comment_lines` template filter, and names inside `ref()` / `source()` are written with `jinja_str` (`ref_jinja`, `source_jinja`).
   CTE bodies are indented with `sql_indent` (`escaping.indent_sql`), which never adds spaces inside a quoted literal, so a literal with a line break keeps its value.
   Any escaped text in a generated dbt file raises `INF-SEC-005` and blocks the mapping for review.
   Every escaping function lives in `core/escaping.py`, identical in both skills.

## Target `dbt-core v1` Project Layout

```text
<target_dbt_project>/
├── dbt_project.yml                  # dbt-core v1 config + mapped $$MAPPINGVARIABLE vars
├── packages.yml                     # Pre-vendored locally for air-gap (dbt-utils, dbt-audit-helper, dbt-audit-helper-ext)
├── selectors.yml                    # One selector per Informatica WORKFLOW
├── macros/
│   ├── infa_compat/                 # Informatica compatibility macros (infa_is_spaces, infa_add_to_date, etc.)
│   └── mapplets/                    # Shared expression mapplets
├── models/
│   ├── staging/<source_system>/
│   │   ├── _<source_system>__sources.yml
│   │   ├── _<source_system>__models.yml
│   │   └── stg_<source_system>__<table>.sql
│   ├── intermediate/<domain>/
│   │   ├── _int_<domain>__models.yml
│   │   └── int_<mapping>__<stage>.sql
│   └── marts/<domain>/
│       ├── _<domain>__models.yml    # Includes dbt-core v1 enforced model contracts for schema-freeze
│       └── <target_table>.sql
├── snapshots/                       # SCD Type 2 snapshots
├── tests/                           # Singular data tests + reject-stream assertions
├── offload/
│   └── <workflow>_offload.yml       # Apache Hop / dlt / Airbyte offload specifications
└── airflow/
    └── dags/
        └── dag_<workflow_name>.py   # Generated Airflow + astronomer-cosmos DAG
```

Every generated `.sql` file begins with a deterministic provenance header comment (and YAML/Python files use `#` comments, avoiding cross-filetype comment corruption):

```sql
-- Source: folder=Conversion_From_Infa | workflow=wf_m_employees_load | mapping=m_employees_load
-- Complexity: MEDIUM | Engine: deterministic | Source SHA256: 8f3a2c...
```

## Corporate OSS Apache Airflow (`astronomer-cosmos`) DAG Generation

PowerCenter `WorkflowIR` (`WORKFLOW`, `SESSION`, `WORKFLOWLINK`, `COMMAND`, `DECISION`, `EVENTWAIT`, `SCHEDULEINFO`) compiles directly into corporate OSS Apache Airflow DAGs using **`astronomer-cosmos`** in air-gapped local execution mode:

| PowerCenter Workflow Element | Airflow + `astronomer-cosmos` Equivalent |
| :--- | :--- |
| `WORKFLOW` with one `SESSION` task and no shared staging reads | Single `DbtDag` loading the manifest slice of the workflow's models (`DBT_MANIFEST_SLICES`). |
| `WORKFLOW` with several sessions, shared staging reads, or `COMMAND` / `EVENTWAIT` / `OFFLOAD_ETL` tasks | Standard Airflow `DAG` combining one `DbtTaskGroup` per session (each on its own manifest slice) with sibling `FileSensor` / Hop `BashOperator` tasks wired via `>>` according to `WORKFLOWLINK`, and a `shared_staging_gate` sensor before each group that reads shared staging views. |
| `COMMAND` task | Offload manifest entry plus a fail-closed task (`INF-DAG-007`) until a reviewer sets the replacement command in `overrides.yml` `command_overrides`; the proposal lists the scrubbed legacy commands. The reviewed command runs through a `BashOperator` subclass with no templated fields, so Airflow renders no Jinja in it. |
| `WORKFLOWLINK` with conditional expression | Airflow `BranchPythonOperator` or `TriggerRule` matching upstream task status. |
| `MAPPINGVARIABLE` / `WORKFLOWVARIABLE` | Airflow DAG `params` / `Variable` passed into `ProjectConfig(dbt_vars={...})`. |
| `SCHEDULER` / `SCHEDULEINFO` | Follows the reviewed proposal `trigger` block: `external_scheduler` gives `schedule=None` (runs started by **BMC Control-M** via Airflow REST API / CLI) and documents the legacy schedule in the DAG (`INF-DAG-008`); `airflow_schedule` gives the exact cron in `trigger.timezone`, or fails closed (`INF-DAG-006`). `max_active_runs` comes from `trigger.max_active_runs` (default 1). |

The dbt project path, dbt executable, `profiles.yml` path and dbt target in every DAG come from `convert --airflow-dbt-project-path --airflow-dbt-executable --airflow-profiles-yml --airflow-dbt-target` (the same flags as odi2dbt), so the DAGs deploy without hand edits.
With `--airflow-dags-dir <dir>`, the DAG files go straight into `<dir>`.

### Reference Generated Air-Gapped Cosmos DAG Pattern

```python
# Source: folder=Conversion_From_Infa | workflow=wf_m_employees_load | SHA256: 8f3a2c...
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ExecutionMode, LoadMode, ProfileConfig, ProjectConfig, RenderConfig

DAG_ID = "wf_m_employees_load"
DBT_GROUP_ID = "dbt_wf_m_employees_load"
DBT_PROJECT_PATH = Path("/opt/airflow/dbt/enterprise_dwh")
DBT_EXECUTABLE_PATH = "/opt/airflow/venvs/dbt-core-v1/bin/dbt"  # Pre-installed air-gapped dbt-core v1 binary
DBT_MANIFEST_SLICES = {"dbt_wf_m_employees_load": {"models": ["dim_party", "dim_departments"], "reads": []}}

wf_m_employees_load = DbtDag(
    dag_id=DAG_ID,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Started by the external scheduler (Control-M) through the Airflow API
    catchup=False,
    project_config=ProjectConfig(
        dbt_project_path=DBT_PROJECT_PATH,
        manifest_path=_dbt_manifest_slice(DBT_GROUP_ID),  # this group's slice, not the estate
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
    tags=["informatica_migration", "domain_hr"],
)
```

Using `LoadMode.DBT_MANIFEST` with a small per-group slice of the `dbt parse` manifest and `ExecutionMode.LOCAL` against an internal virtualenv ensures zero runtime network access, fast Airflow scheduler parsing at any estate size, and clean integration with pre-vendored `dbt-core v1` packages.

### DAG layout at estate scale (#90)

One DAG per workflow keeps blocked units and trigger settings apart, but a DAG that loads the manifest of the whole estate makes every DAG file parse in time proportional to the estate.
Each generated DAG therefore declares `DAG_ID` and `DBT_MANIFEST_SLICES` (the models each Cosmos group runs and the shared staging views it reads), and each group loads only its own slice: `target/dag_manifests/<dag_id>.<group_id>.<hash>.json`.
`inf2dbt dag-manifests` writes the slices after `dbt parse`; the slicer (`core/dag_manifests.py`, the same file in both skills) reads the declarations with `ast`, never runs a DAG file, and fails closed per group (a blocked slice, which the DAG refuses at import) on an unknown or ephemeral model, a model built by two DAGs, a needed model that no DAG builds, an undeclared or held-back shared view, or a model file newer than the manifest.
Ephemeral models are joined through and are not tasks; an ephemeral model with data tests stays as an empty task so that its tests run.
Staging views over sources are built once per deployment by the `inf2dbt__shared_staging` DAG with one `dbt run` of the views whose version changed, and each consumer waits for them in a `shared_staging_gate` sensor; a view is held back (and its readers blocked) when it is not a view over sources only, has data tests, uses `var()`/`env_var()`, or has a TODO placeholder.
`validate` runs the slicer as its `dag_manifests` gate (`INF-VAL-008`, with `--dbt-compile`).
`convert` reports a model that two DAGs would build (`INF-DAG-009`, for example a staging model approved as a table) and guards each of those DAGs, before `dag-manifests` would block them.
The slicer also blocks a group whose YAML or `dbt_project.yml` is newer than the manifest, records the SHA-256 of `dbt_project.yml` with the model files, and seals each slice (`content_sha256`), so a DAG refuses a stale or hand-edited slice at import.
The shared staging DAG drops the record of a view before it rebuilds it, so readers wait during the build and after a failed one.

| Synthetic estate (Airflow 2.11.2, Cosmos 1.16.0) | DAG files | Median s per DAG file | p95 s | Max s | Peak RSS MB |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 100 mappings in workflows, whole manifest (before) | 66 | 0.058 | 0.455 | 2.331 | 430 |
| 500 mappings in 334 workflows, whole manifest (before) | 334 | 0.239 | 2.508 | 9.740 | 6877 |
| 500 mappings in 334 workflows, per-group slices (after, with the shared staging DAG) | 335 | 0.015 | 0.019 | 0.087 | 167 |

The two "before" rows were measured on the parent commit under a heavier machine load than the "after" row.

Each measurement loads the generated DAG folder once with `DagBag` in a fresh process (`tests/integration/dagbag_probe.py`, cache off); a sample is one file's parse time from `dagbag_stats`.
The `airflow-dagbag` CI job builds a 500-mapping estate and checks the parse time per DAG file against a budget (`tests/integration/test_airflow_dagbag_scale.py`).

Folder, workflow, mapping and task names come from the export: the templates write them with `hash_comment` in comments (one line, PEP 263 coding cookie broken), `py_str` / `py_literal` in Python literals, and `airflow_literal` in `op_kwargs`, `bash_command` and `FileSensor` `filepath`, which Airflow renders as Jinja.
A multi-line value that skips these filters fails the render (`UnsafeTemplateValueError`).
The generated DAG writes string literals in Python `repr` form (`'...'`), not JSON.
