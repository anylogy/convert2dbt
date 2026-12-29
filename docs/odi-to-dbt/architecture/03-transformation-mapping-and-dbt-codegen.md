# 03 - dbt Hierarchy Proposal, Transformation Mapping, and Airflow/Cosmos Codegen

This document defines E-vs-T decoupling for ODI Knowledge Modules, the automated `odi2dbt propose` hierarchy planner, the complete ODI 12c component and KM transformation matrix, expression/substitution lowering, target `dbt-core v1` layout, and air-gapped Apache Airflow (`astronomer-cosmos`) DAG generation.

## Decoupling Extraction ("E") from Transformation ("T")

ODI 12c blurs extraction and transformation inside a single mapping by attaching a **Loading Knowledge Module (`LKM`)** to move data across technologies (for example, Flat File -> Oracle, Oracle -> Hive via Sqoop, or heterogeneous database links) and an **Integration Knowledge Module (`IKM`)** to load the target.
`dbt-core v1` is strictly a **T** (in-warehouse SQL transformation) engine.
During Stage 2 assessment and proposal:

- Every `LKM` performing cross-engine transport (file ingestion, Sqoop, JDBC cross-DB copy) and every `JKM` CDC journal reader is decoupled into an **Extraction Offload Manifest** (`dlt`, self-hosted `Airbyte`, CDC, or **Apache Hop**) that lands raw data into a warehouse staging schema (`raw_<source_model>`).
- All in-warehouse set-based transformations (`DATASET`, `JOIN`, `FILTER`, `EXPRESSION`, `AGGREGATE`, `LOOKUP`, `SPLIT`, `SET`, `IKM` merge/append/SCD, `CKM` checks) are generated as clean `dbt-core v1` models, snapshots, and tests reading from `{{ source(...) }}`.

## Automated dbt Model Hierarchy Suggester (`propose`)

Before creating any dbt or Airflow artifacts, `odi2dbt propose` synthesizes a concrete, reviewable **`HierarchyProposal`** saved to `.odi2dbt/proposals/<artifact>.yml` and rendered in TOON or Markdown tree format.

### Hierarchy Derivation Rules

1. **Staging Layer (`models/staging/<source_model>/stg_<source_model>__<table>.sql`, `view`):**
   Proposed 1:1 per distinct source `DATASTORE` (or post-offload `FILE` landing table), normalizing column types, aliases, and source-side `FILTER` / `ExecOnHint='S'` predicates.
   Generates `_<source_model>__sources.yml` with source column contracts and `CKM` source-level tests.
2. **Intermediate Layer (`models/intermediate/<folder>/int_<mapping>__<branch>.sql`, `ephemeral`):**
   Proposed when a mapping contains a shared fan-out (`SPLIT` or multi-target branch), a multi-hop `JOIN`/`AGGREGATE`/`LOOKUP` chain (`>= 3` transform components), or a referenced `REUSABLEMAPPING`.
3. **Marts Layer (`models/marts/<folder>/<target_table>.sql`, `table` or `incremental`):**
   Proposed 1:1 per target `DATASTORE` (preserving exact legacy `<SnpTable>` / `<SnpCol>` names under `schema_freeze: true`).
   Materialization is derived directly from the target node's `IKM` and KM options.
4. **Snapshots Layer (`snapshots/snp_<target_table>.sql`):**
   Proposed automatically whenever a target uses `IKM ... Slowly Changing Dimension` (`IntgType='SLOWLY_CHANGING_DIMENSION'`).
   Once a reviewer records the column roles in `scd2_targets`, the snapshot reads `<target>__scd2_input` and the mart `<target>` is a view over the snapshot in the legacy layout.
5. **Macros Layer (`macros/`):**
   Proposed for reusable ODI `SnpMapExpr` helper patterns, `REUSABLEMAPPING` logic shared across multiple mappings, and portable SQL macros replacing ODI substitution helpers.
6. **Tests & Contracts (`_<folder>__models.yml`):**
   Proposed automatically from target `SnpKey` (`PK`/`UK`/`FK`), `SnpCol.ColMandatory='1'`, and `CKM` (`FLOW_CONTROL` / `STATIC_CONTROL`) rules.
7. **Orchestration Plan (`selectors.yml` + `airflow/dags/dag_<pkg_or_mapping>.py`):**
   Proposed 1:1 per mapping (or per package that runs one mapping), including any companion Airflow tasks for decoupled `LKM` offload or non-SQL package steps (`StepType='O'` / `'T'`).

### Interactive Suggest-Then-Create Workflow

1. Run `odi2dbt propose --ir-dir .odi2dbt/ir --mapping <name>` (or `--package <name>`).
2. Review the emitted TOON/Markdown tree (layer assignments, `IKM` materializations, `CKM` tests, offload tasks, and Airflow DAG layout).
3. Record any naming, schema, materialization, or KM option overrides in `overrides.yml` and approve the proposal before executing `odi2dbt convert`.

## ODI 12c-to-`dbt-core v1` Knowledge Module (KM) Matrix

| ODI Knowledge Module / Pattern | `dbt-core v1` Target Construct | Deterministic Mapping Rules & Guards |
| :--- | :--- | :--- |
| **`IKM ... Control Append`** (`TRUNCATE=true` or `DELETE_ALL=true`) | `materialized='table'` | Full refresh table rebuild; preserves exact target column order (`schema_freeze: true`). |
| **`IKM ... Control Append`** (`TRUNCATE=false`, `DELETE_ALL=false`) | `materialized='incremental'`, `incremental_strategy='append'` | Appends new rows; requires watermark predicate or `is_incremental()` guard (emit `ODI-GEN-006` warning if no incremental filter exists). |
| **`IKM ... Incremental Update` / `IKM ... Merge`** | `materialized='incremental'`, `incremental_strategy='merge'` | Extracts `unique_key` from target `SnpKey` (`ConsType='PK'` / `'UK'`) or KM `UPDATE_KEY` option; emits `ODI-GEN-006` if `unique_key` cannot be determined. |
| **No `IKM`, several `IKM`s, an unknown `IKM`, or truncate/insert options that are missing or not `true`/`false`** | `materialization: unresolved` in the proposal | The load strategy is an open decision, never a default: the proposal lists it under `Open Decisions` and in `review_blockers`, and the reviewer sets `materialization_overrides` in `overrides.yml` (or edits `materialization` in the proposal and re-approves it as `MODIFIED`); deleting the review blocker alone does not decide it. Until then, convert emits `ODI-GEN-011` (`ODI-GEN-006` for unsupported options) and a `TODO(odi2dbt)` placeholder model that loads zero rows, so `validate` fails. |
| **`IKM ... Slowly Changing Dimension`** (`IntgType='SLOWLY_CHANGING_DIMENSION'`) | `dbt snapshot` (`snapshots/snp_<target>.sql`) | `ODI-GEN-003` until `overrides.yml` `scd2_targets` records a role for every column. The message lists the roles in the ODI model (`ScdColType`: `NK` natural key, `IR` add row on change, `ST`/`ET` start and end, `CR` current flag, `SK` surrogate key). `analyze/scd2.py` then keeps the natural key and tracked columns as the snapshot's input. |
| **`CKM ...`** (`FLOW_CONTROL=true` / `STATIC_CONTROL=true`) | `dbt` data tests + model `contract: {enforced: true}` | Converts `PK`/`UK` -> `unique` + `not_null`, `FK` -> `relationships`, `ColMandatory='1'` -> `not_null`, `SnpCond` -> `dbt_utils.expression_is_true` (or singular SQL test). |
| **`LKM File to SQL` / `LKM ... SQOOP` / `LKM SQL to ...`** | `sources.yml` + `OFFLOAD_ETL` manifest | Decouples extraction into `dlt` / `Apache Hop` / Spark offload (`ODI-ANA-003`); dbt reads landed staging table via `{{ source(...) }}`. |
| **`JKM ...` (`JOURNALIZED_DATA_ONLY=true`)** | `sources.yml` (CDC stream) + `incremental` model | Decouples CDC capture into Debezium/GoldenGate/Airbyte CDC offload (`ODI-ANA-003`) and adds `is_incremental()` watermark filter. |
| **Custom KM / Procedure (`JYTHON`, `GROOVY`, `OS`)** | `OFFLOAD_ETL` or `MANUAL_REDESIGN` | Fails loud with `ODI-GEN-001`; emits companion Airflow `BashOperator` / `PythonOperator` or `Apache Hop` stub. |

## ODI 12c Component-to-`dbt-core v1` Transformation Matrix

### Tier 1 - Direct Deterministic SQL Lowering

| ODI `SnpMapComp.TypeName` | Target `dbt-core v1` SQL Pattern | Deterministic Rules & Guards |
| :--- | :--- | :--- |
| **`DATASTORE` (Source)** | `{{ source('<model>', '<table>') }}` | Uses `SnpTable.ResName` / `TableName`; applies `SnpMapAttr` projections. |
| **`DATASTORE` (Target)** | Final `SELECT` in mart model | Enforces exact `<SnpCol>` column names and order (`schema_freeze: true`). |
| **`DATASET`** | Flattened `FROM` + `JOIN` + `WHERE` CTE | Unfolds embedded 11g-style source datastores, joins, and filters into standard ANSI SQL CTEs. |
| **`EXPRESSION`** | Projected `SELECT` CTE | Resolves `SnpMapExpr.ParsedTxt` via `SnpMapExprRef` and transpiles via `sqlglot`. |
| **`FILTER`** | `WHERE <condition>` CTE | Transpiles `FILTER_CONDITION` property via `sqlglot`. |
| **`JOIN`** | `INNER` / `LEFT` / `RIGHT` / `FULL OUTER` / `CROSS JOIN` | Reads `JOIN_TYPE` / `IS_LEFT_OUTER` / `IS_RIGHT_OUTER` and `JOIN_CONDITION` (`SnpMapProp` + `SnpMapExpr`). |
| **`AGGREGATE`** | `SELECT ..., AGG(...) GROUP BY ...` | Maps `GrpFunc` (`AUTO`, `SUM`, `COUNT`, `MIN`, `MAX`, `AVG`) and `GROUP_BY` / `HAVING`; enforces **`ODI-GEN-002`** guard if non-grouped pass-through attributes are ambiguous. |
| **`LOOKUP`** | `LEFT JOIN` (or deduplicated `QUALIFY ROW_NUMBER()`) | Maps `LOOKUP_CONDITION` and `MULTIPLE_MATCH_ROWS` (`FIRST`/`LAST` -> deterministic `ROW_NUMBER()`; `ANY` -> emits **`ODI-GEN-004`** warning requiring tie-breaker in `overrides.yml`). |
| **`SORT`** | `ORDER BY` (or window `ORDER BY`) | Drops redundant mid-pipeline `ORDER BY` unless feeding `RANK`/`ROW_NUMBER` or final output. |
| **`DISTINCT`** | `SELECT DISTINCT ...` | Preserves exact attribute projection. |
| **`SET`** | `UNION` / `UNION ALL` / `INTERSECT` / `EXCEPT` (`MINUS`) | Reads `SET_OPERATION_TYPE` property and aligns column aliases across input connection points. |
| **`SPLIT`** | Shared `int_` CTE + per-branch `WHERE <split_cond>` mart models | Each output connection point (`CpOrder`) condition becomes a dedicated downstream branch, mirroring Informatica `Router`. |
| **`SUBQUERY_FILTER`** | `WHERE EXISTS (...)` / `WHERE col IN (SELECT ...)` | Lowers semi-join / anti-join (`NOT EXISTS`) deterministically. |
| **`REUSABLEMAPPING`** | Ephemeral `int_` model or inline CTE | Binds `INPUTSIGNATURE` attributes to caller inputs and projects `OUTPUTSIGNATURE` attributes. |

### Blocked Attributes That a Model Does Not Read

An `EXPRESSION` attribute that cannot be converted blocks only the models that read it.
`_resolve_blocked_items` in `convert/deterministic.py` decides this once all models are written; an unread attribute becomes `NULL` with `ODI-GEN-016`.

### Component Property Accounting

ODI exports a component property only when the designer set it, so a present property is a non-default setting.
Every property and connector-point property of a Tier 1 transform component must be read by the converter or listed as safe to ignore, with the reason, in `odi2dbt/ingest/property_accounting.py`.
Any other property blocks the component with `ODI-GEN-007`.

### Tier 2 - Complex Patterns (Hybrid LLM Refinement)

| ODI Construct | Target `dbt-core v1` Pattern | Escalation / Guard |
| :--- | :--- | :--- |
| **`PIVOT` / `UNPIVOT`** | Conditional aggregation (`MAX(CASE WHEN ...)`) or dialect `UNPIVOT`/`UNION ALL` | Escalated to the hybrid LLM engine for target-dialect idiomatic lowering. |
| **`TABLE_FUNCTION`** | Recursive CTE / `GENERATE_SERIES` / `UNNEST` (e.g., `MAP Load Date Dim`) | Escalated to the hybrid LLM engine when calling Oracle pipelined/table functions (`ODI-PRS-003`). |
| **`DIMENSION` / `CUBE`** | Surrogate key + star-schema mart / rollup aggregate models | Extracts level/hierarchy metadata from ODI OLAP components (`odi_adwc_sample.xml`) and refines via the hybrid LLM engine. |
| **Oracle Proprietary SQL & `odiRef` Macros** | Standard ANSI SQL + dbt Jinja macros (`{{ this }}`, `{{ run_started_at }}`, `{{ var(...) }}`) | Deterministic table replaces common `odiRef` patterns; unrecognized `<%=odiRef...%>` escalates with **`ODI-PRS-003`**. |

### Tier 3 - Unsupported / Non-SQL Constructs (Fail-Loud Offload)

| ODI Construct | Handling | Diagnostic |
| :--- | :--- | :--- |
| **`FILE` Source/Target (Flat File)** | Emit `dlt` / `Apache Hop` offload manifest + `sources.yml` stub | `ODI-ANA-003` |
| **Sqoop / Hive-HBase / Cross-DB `LKM`** | Emit `dlt` / `Airbyte` / Spark offload manifest | `ODI-ANA-003` |
| **Jython / Groovy / OS Command Package Step** | Emit Airflow companion operator stub or `MANUAL_REDESIGN` | `ODI-GEN-001` / `ODI-ANA-004` |

## ODI Expression and Substitution Translation Pipeline

1. **Resolve `SnpMapExprRef` Placeholders:** Substitute `@{R0}`, `@{R1}` tokens in `ParsedTxt` using exact upstream `comp_alias.attr_name` references (avoiding column-name ambiguity across joins).
2. **Translate ODI Variables & Substitution API:**
   - `#PROJECT.VAR_NAME` / `#GLOBAL.VAR_NAME` / `#VAR_NAME` -> `{{ var('var_name') }}` (binding verified against `--vars` / `SnpVar`; unbound emits `ODI-ING-002`).
   - Common `<%=odiRef.get...()%>` calls (such as `getSession("SESS_NO")` -> `'{{ invocation_id }}'`, `getObjectName(...)` -> `{{ ref(...) }}` / `{{ source(...) }}`, `getPrevStepLog(...)` -> escalated with `ODI-PRS-003`).
3. **AST Transpilation via `sqlglot`:** Parse source expression using the source datastore's ODI technology dialect (`oracle`, `postgres`, `teradata`, `spark`, `tsql`, `duckdb`) and transpile cleanly to `--target-dialect` (handling Oracle `NVL` -> `COALESCE`, `DECODE` -> `CASE`, `SYSDATE` -> `CURRENT_TIMESTAMP`, `TO_DATE`/`TO_CHAR` format normalization, `(+)` outer join syntax).
4. **Fail-Loud Guard:** Unparseable expressions or unrecognized `odiRef` macros never emit broken raw syntax silently; they emit `ODI-PRS-001` / `ODI-PRS-002` / `ODI-PRS-003` and escalate to the hybrid LLM engine (or fail in `--mode deterministic`).
5. **Escape Export Text for dbt:** The transpiled SQL holds export literals and identifiers, which dbt would render as Jinja.
   `escape_with_placeholders` runs `escaping.jinja_text` on each stretch of SQL between generator placeholders, then splices in the generator's own Jinja (`{{ var('...') }}`, `'{{ invocation_id }}'`).
   Quoted identifiers (`quote_ident`), provenance headers (`provenance_name`) and TODO comments are escaped the same way; names inside `ref()` / `source()` / `config()` are written with `jinja_str`.
   CTE bodies and set-operation branches are indented with `escaping.indent_sql`, which never adds spaces inside a quoted literal, so a literal with a line break keeps its value.
   Any escaped text in a generated file raises `ODI-SEC-008` and blocks the mapping for review.

## Target `dbt-core v1` Project Layout

```text
<dbt_project>/
├── dbt_project.yml
├── packages.yml                  # Defaults to air-gapped local: vendor/dbt_packages/...
├── selectors.yml                 # One selector per migrated ODI mapping
├── macros/
│   ├── odi_compat.sql            # Portable helper macros (e.g., date/null helpers)
│   └── ...
├── snapshots/
│   └── snp_<target_table>.sql    # Emitted for IKM Slowly Changing Dimension mappings
├── models/
│   ├── staging/<source_model>/
│   │   ├── _<source_model>__sources.yml
│   │   └── stg_<source_model>__<table>.sql
│   ├── intermediate/<folder>/
│   │   └── int_<mapping>__<branch>.sql
│   └── marts/<folder>/
│       ├── _<folder>__models.yml  # Schema-freeze contracts + CKM-derived data tests
│       └── <target_table>.sql
├── offload/                      # Generated only when LKM / FILE / JKM / non-SQL steps exist
│   └── <mapping>_offload_manifest.yml
└── airflow/dags/
    └── dag_<pkg_or_mapping>.py   # Corporate OSS Airflow + astronomer-cosmos DAG
```

## Corporate OSS Apache Airflow (`astronomer-cosmos`) DAG Generation

Every mapping (or package that runs one mapping) emits one air-gapped Python DAG using `astronomer-cosmos` (`ExecutionMode.LOCAL`, `LoadMode.DBT_MANIFEST` on a per-group manifest slice, `schedule=None` for BMC Control-M external triggering).
The dbt project path, dbt executable, `profiles.yml` path and dbt target come from `convert --airflow-dbt-project-path --airflow-dbt-executable --airflow-profiles-yml --airflow-dbt-target` (the same flags as inf2dbt), so the DAGs deploy without hand edits.
With `--airflow-dags-dir <dir>`, the DAG files go straight into `<dir>`, as in inf2dbt:

```python
# Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER
# Source: folder=DW_DEMO | package=PKG_LOAD_SALES | mapping=MAP_LOAD_SALES | SHA256: <sha256>
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ExecutionMode, LoadMode, ProfileConfig, ProjectConfig, RenderConfig

DAG_ID = "odi_pkg_load_sales"
DBT_GROUP_ID = "dbt_pkg_load_sales"
DBT_PROJECT_PATH = Path("/opt/airflow/dbt/odi_migrated")
DBT_EXECUTABLE_PATH = "/opt/airflow/venvs/dbt-core-v1/bin/dbt"
DBT_MANIFEST_SLICES = {"dbt_pkg_load_sales": {"models": ["sales"], "reads": []}}

dag = DbtDag(
    dag_id=DAG_ID,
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
    schedule=None,  # Triggered externally by enterprise scheduler (Control-M) via Airflow REST API
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # proposal trigger.max_active_runs
    tags=["odi2dbt", "odi-12c", "dbt-core-v1"],
)
```

Folder, package, mapping and step names come from the export: the template writes them with `hash_comment` in the header (one line, PEP 263 coding cookie broken), `py_str` / `py_literal` in Python literals, and `airflow_literal` in `op_args` / `op_kwargs`, which Airflow renders as Jinja.
A multi-line value that skips these filters fails the render (`UnsafeTemplateValueError`).

When a single-mapping package includes non-mapping auxiliary steps (`StepType='O'` / `'T'` or decoupled `LKM` offload), or its models read a shared staging view, the emitter switches from `DbtDag` to a standard Airflow `DAG` wrapping a `DbtTaskGroup`, chaining pre-steps (`pre_extract >> dbt_group >> post_step`) strictly in `SnpStep.OkNextStep` order; the `shared_staging_gate` sensor is the entry of the mapping step.

### Packages with several mappings

Each mapping of the package keeps its own proposal, approval, models and DAG, so a blocked mapping does not block the review of the others.
`convert/package_dag.py` adds `dag_package_<package>.py`, which has one task per package step: a `TriggerDagRunOperator` that starts the DAG of a mapping and waits for it, or a task that fails until a person implements a variable step.
The step order, KO branches and joins use the same wiring and gates as a package that runs one mapping (`odi_step_gates.py.j2`, included by both templates).
The other design, one DAG with a dbt task group per mapping, was not chosen: approving or blocking one mapping would then change the DAG of all of them.
The package DAG is written only when every mapping of the package has a DAG (`ODI-DAG-004` until then), and `validate` checks that every DAG it starts exists (`ODI-VAL-011`).
Between steps, a mapping still reads a table that an earlier step loads through `source()`, in the schema that ODI loads; `assess` reports it (`ODI-ASM-013`), because dbt must build the earlier model in that schema.

### DAG layout at estate scale (#90)

One DAG per mapping keeps blocked units and trigger settings apart, but a DAG that loads the manifest of the whole estate makes every DAG file parse in time proportional to the estate.
Each generated DAG therefore declares `DAG_ID` and `DBT_MANIFEST_SLICES` (the models each Cosmos group runs and the shared staging views it reads), and each group loads only its own slice: `target/dag_manifests/<dag_id>.<group_id>.<hash>.json`.
`odi2dbt dag-manifests` writes the slices after `dbt parse`; the slicer (`core/dag_manifests.py`, the same file in both skills) reads the declarations with `ast`, never runs a DAG file, and fails closed per group (a blocked slice, which the DAG refuses at import) on an unknown or ephemeral model, a model built by two DAGs, a needed model that no DAG builds, an undeclared or held-back shared view, or a model file newer than the manifest.
Ephemeral models are joined through and are not tasks; an ephemeral model with data tests stays as an empty task so that its tests run.
Staging views over sources are built once per deployment by the `odi2dbt__shared_staging` DAG with one `dbt run` of the views whose version changed, and each consumer waits for them in a `shared_staging_gate` sensor; a view is held back (and its readers blocked) when it is not a view over sources only, has data tests, uses `var()`/`env_var()`, or has a TODO placeholder.
`validate` runs the slicer as its `dag_manifests` gate (`ODI-VAL-010`).
`convert` reports a model that two DAGs would build (`ODI-DAG-003`, for example a staging model approved as a table) and guards each of those DAGs, before `dag-manifests` would block them.
The slicer also blocks a group whose YAML or `dbt_project.yml` is newer than the manifest, records the SHA-256 of `dbt_project.yml` with the model files, and seals each slice (`content_sha256`), so a DAG refuses a stale or hand-edited slice at import.
The shared staging DAG drops the record of a view before it rebuilds it, so readers wait during the build and after a failed one.

| Synthetic estate (Airflow 2.11.2, Cosmos 1.16.0) | DAG files | Median s per DAG file | p95 s | Max s | Peak RSS MB |
| :--- | :--- | :--- | :--- | :--- | :--- |
| ODI 100 mappings, one DAG per package, whole manifest (before) | 100 | 0.090 | 0.233 | 0.852 | 419 |
| ODI 500 mappings, whole manifest (before) | 500 | 0.422 | 1.233 | 9.439 | 6784 |
| ODI 500 mappings, per-group slices (after, with the shared staging DAG) | 501 | 0.007 | 0.008 | 0.084 | 161 |

The two "before" rows were measured on the parent commit under a heavier machine load than the "after" row.

Each measurement loads the generated DAG folder once with `DagBag` in a fresh process (`tests/integration/dagbag_probe.py`, cache off); a sample is one file's parse time from `dagbag_stats`.
The `airflow-dagbag` CI job builds a 500-mapping estate and checks the parse time per DAG file against a budget (`tests/integration/test_airflow_dagbag_scale.py`).

