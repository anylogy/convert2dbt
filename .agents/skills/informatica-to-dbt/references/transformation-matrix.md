# Informatica-to-dbt-core v1 Transformation Matrix

Load this reference when refactoring or reviewing Informatica PowerCenter transformations into `dbt-core v1` SQL models.

## Tier 1 - Direct Deterministic Lowering

| Informatica Node | dbt-core v1 SQL Pattern | Mandatory Rules |
| :--- | :--- | :--- |
| **Source Definition** | `{{ source('src', 'table') }}` | Register schema and `<SOURCEFIELD>` datatypes in `_sources.yml` and deduplicate into `stg_<src>__<table>.sql`. |
| **Source Qualifier** | `SELECT ... FROM {{ ref('stg_...') }} WHERE ...` | Transpile `Sql Query` override via `sqlglot` from source `DATABASETYPE` to target dialect; otherwise apply `Source Filter`, `User Defined Join`, and `Select Distinct`. |
| **Expression** | Projection CTE (`SELECT ..., <expr> AS col`) | Evaluate `LOCAL VARIABLE` (`V`) ports sequentially top-to-bottom; carry bypassed ancestor columns forward cleanly. |
| **Filter** | `WHERE <condition>` | Preserve Informatica NULL-drop semantics (`NULL` evaluates as `FALSE`). |
| **Router** | Per-group CTEs (`<rtr>__<group>`) | Emit one CTE per named group predicate; synthesize `DEFAULT1` as `WHERE NOT (COALESCE(c1, FALSE) OR COALESCE(c2, FALSE) ...)`. |
| **Joiner** | `INNER` / `LEFT` / `FULL OUTER JOIN` | Honor Master/Detail polarity: **`Master Outer Join`** keeps all **Detail** rows (`detail LEFT JOIN master`); **`Detail Outer Join`** keeps all **Master** rows (`master LEFT JOIN detail`). |
| **Connected Lookup** | `LEFT JOIN` CTE | `Use First Value` and `Use Last Value` deduplicate via `ROW_NUMBER() OVER (PARTITION BY keys ORDER BY <lookup ports> ASC/DESC) = 1`. `Use Any Value` emits `INF-GEN-004` (`WARNING`) in `assess` and `convert`, naming the tie-break columns, and deterministically selects the first row in default cache order (`ROW_NUMBER() = 1` over lookup ports `ASC`). A `Lookup Source Filter` (mapping or session level) becomes a `WHERE` on the lookup source CTE; a filter with `?port?` input references, a filter that cannot be transpiled, or a filter together with a `Lookup Sql Override` blocks (`INF-GEN-006`). `Report Error`, dynamic lookups, and self-lookups are blocked fail-closed (`INF-GEN-006`). |
| **Aggregator** | `SELECT ..., AGG(...) GROUP BY ...` | Group on `EXPRESSIONTYPE = 'GROUPBY'` ports; lower conditional aggregates (`SUM(x, cond)` -> `SUM(CASE WHEN cond THEN x END)`). Non-grouped ports return the last row of each group: they are blocked (`INF-GEN-002`, `INF-GEN-006`) unless `overrides.yml` `row_order` gives the input order. Without group-by ports, add `HAVING COUNT(*) > 0`: PowerCenter outputs no row for empty input, while SQL returns one all-`NULL` row. |
| **Sorter** | `SELECT DISTINCT` (if `Distinct = YES`) | Drop redundant mid-pipeline `ORDER BY`; carry sort keys into downstream `RANK()` / `LAG()` / `LEAD()` windows. |
| **Rank** | Window CTE + filter CTE (`WHERE rankindex <= N`) | Avoid dialect-specific `QUALIFY` so SQL compiles on PostgreSQL and Oracle as well as DuckDB/Spark. |
| **Union** | `UNION ALL` | Align column positions and apply explicit `CAST()` to unified datatypes across all input groups. |
| **Sequence Generator** | `ROW_NUMBER()` after the highest number in `{{ this }}` | Blocked (`INF-GEN-006`) unless `overrides.yml` `sequences` records its next value and `row_order` the order of the rows it numbers (`INF-GEN-031`, see [overrides.md](overrides.md)). A shared, reusable or cycling sequence stays blocked: use a hash surrogate key or a shared database sequence (`INF-GEN-005`). |

## Transformation attribute accounting

Every `TABLEATTRIBUTE` of a Source Qualifier, Filter, Expression, Router, Joiner, Aggregator, Sorter, Rank, Lookup, or Update Strategy (after session-level overrides) must be read by the converter or listed as safe to ignore, with its default, in `src/inf2dbt/ingest/attribute_accounting.py`.
Any other attribute with a non-empty value, and any listed attribute set to a value that is not known to be safe, blocks the mapping (`INF-GEN-006`) and names the attribute.
To accept a new attribute, add a rule with the reason it does not change the result, or teach the converter to reproduce it.

## Tier 2 - Hybrid Refinement Patterns (`HYBRID_LLM`)

| Informatica Node | dbt-core v1 Refactor Pattern | Escalation / Review Notes |
| :--- | :--- | :--- |
| **Update Strategy** | `materialized='incremental'` + `unique_key` | In a data-driven session, the flag expression is traced through the dataflow: `DD_*` constants, the numbers `0` to `3`, `IIF`, `DECODE` with a default, and ports that carry them (Expression ports, connectors, Router groups, input defaults). A flag that cannot be traced to a closed set of operations blocks (`INF-GEN-006`). `DD_*` constants anywhere in an expression are translated to their numbers. `DD_INSERT` + `DD_UPDATE` with a primary key lowers to an incremental `merge` updating only connected columns (`merge_update_columns`). `DD_UPDATE`-only, `DD_DELETE`, `DD_REJECT`, and upserts without a primary key are blocked fail-closed (`INF-GEN-006`); hooks are forbidden (`INF-VAL-005`). |
| **Insert-only load on a keyed target** | `materialized='incremental'`, `incremental_strategy='append'` + anti-join | "Treat source rows as Insert" (or data-driven flags that are all `DD_INSERT`) with a target `PRIMARY KEY` and `Truncate target table option = NO` appends only rows whose key is not in `{{ this }}`: PowerCenter rejects a duplicate-key insert and keeps the existing row, so this is never a `merge`. The first run needs a backfill of the existing table. Without a primary key the load stays a plain append. |
| **Pre SQL that truncates the target itself** | `materialized='table'` | One `TRUNCATE TABLE [schema.]<target>` statement, with an optional `DROP STORAGE` or `REUSE STORAGE`, means the same as `Truncate target table option = YES`, with an `INF-GEN-027` warning that asks to confirm the schema when the export does not give it. Any other table, a second statement, a parameter or a quoted name keeps the Pre SQL blocked (`INF-GEN-006`). Post SQL is always blocked. |
| **Dynamic Lookup** | Intra-batch dedup + incremental `merge` | Blocked fail-closed deterministically (`INF-GEN-006`). Replace mutable cache (`NewLookupRow = 0/1/2`) with `ROW_NUMBER() OVER (PARTITION BY bk ORDER BY event_ts DESC) = 1` + incremental `merge` or `dbt snapshot` after SME review. |
| **Unconnected Lookup (`:LKP.*`)** | Hoisted `LEFT JOIN` CTE | In an Expression, the arguments become columns, the Lookup becomes a join that keeps one row per input row, and the call becomes the joined column, so the `IIF` around it stays as it is. No match gives `NULL`; port defaults have no effect. A Lookup that reads the mapping's own target reads `{{ this }}` as it was before the run (`INF-GEN-030`) when the target is loaded incrementally, the Lookup is cached, and it uses the target's connection. Blocked (`INF-GEN-006`): `Use All Values`, `Report Error`, a dynamic or persistent cache, a wrong number of arguments, and an argument that reads a variable with state. Calls in other transformations and in mapplets stay blocked (`INF-GEN-001`). |
| **Stateful `LOCAL VARIABLE`** | `LAG` / `LEAD` / `ROW_NUMBER` / running `SUM() OVER` | A variable at index `i` referencing itself or variable `j >= i` reads the prior row's retained value. `assess` emits `INF-GEN-003` and routes to `HYBRID_LLM`; deterministic conversion blocks it (`INF-GEN-006`) unless a reviewer records the input row order in `overrides.yml` `row_order`. With an entry, previous-row reads, counters, running totals and carried values become window functions, and any other shape stays blocked (see [overrides.md](overrides.md)). |
| **Normalizer** | `UNPIVOT`, `LATERAL`, or `UNION ALL` | Lower `OCCURS > 1` repeating column groups into explicit row expansion CTEs. |

## Blocked ports that a model does not use

One mapping often computes a port for one target and carries it past the others.
When an Expression output cannot be converted, only the models that use it are blocked.
A model that does not use it carries `NULL` in that port, names it in a comment, and gets an `INF-GEN-029` note.

A port counts as used when it feeds a column of the model, a filter, router or join condition, a sort or `row_order` key, or a transformation whose ports are not traced one by one (Aggregator, Rank, Lookup, mapplet, and others).
A port with a side effect (`ERROR`, `ABORT`, `SETVARIABLE`, a stored or external procedure) always blocks.
The mapping stays `PARTIAL`, and its DAG task stays blocked, while any of its models is blocked.

## Tier 3 - Fail-Loud Offload or Manual Redesign

- **Fixed-Width Flat Files / VSAM / XML / HTTP Mediation (`INF-ANA-003`):**
  Route to `OFFLOAD_ETL` and emit an **Apache Hop** manifest under `offload/<workflow>_offload.yml`.
  When only the source is a fixed-width or COBOL file, a reviewer can list it in `overrides.yml` `fixed_width_sources`: Oracle then reads the file through an external table and dbt keeps the logic (see [overrides.md](overrides.md)).
- **Java Transformation / C++ Custom Transformation / Side-Effect Stored Procedure (`INF-GEN-001`):**
  Route to `MANUAL_REDESIGN` or Apache Hop; emit documented `-- TODO(inf2dbt)` stubs instead of inventing SQL.
- **Transaction Control:**
  Redesign as batch-atomic table/incremental commits rather than row-count commit intervals.
