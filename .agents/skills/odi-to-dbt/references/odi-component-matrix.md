# ODI 12c Component & Knowledge Module Quick Reference

## Knowledge Module (KM) -> `dbt-core v1` Mapping

| ODI KM | `dbt-core v1` Construct | Guard / Notes |
| :--- | :--- | :--- |
| `XKM` (`XKM Oracle Extract`, `XKM SQL *`) | In-DB `SELECT` CTE (`DETERMINISTIC`) | Never an offload; executes inside source/target SQL engine. |
| `IKM ... Control Append` / `Insert` with `TRUNCATE_TARGET_TABLE`, `TRUNCATE`, `DELETE_ALL` or `DELETE_TARGET_TABLE` = `true` | `materialized='table'` | Enforces exact `<SnpCol>` column parity (`schema_freeze: true`). |
| `IKM ... Control Append` / `Insert` with all of these options `false` | `materialized='incremental'`, `append` | Option values come from the mapping's physical node, else from the KM defaults (`SnpUserExit`). |
| `IKM ... Append` / `Insert` with no such option exported | `materialized='table'` + review blocker | `ODI-GEN-011`: never guessed. |
| `IKM ... Merge` / `Incremental Update` / `Update` | `materialized='incremental'`, `merge` | `unique_key` from `unique_key_overrides`, then `UPDATE_KEY` (constraint name -> columns), then `KEY_INDICATOR` attributes, then the PK. `UPDATE_INDICATOR=false` -> `merge_exclude_columns`. No key -> `ODI-GEN-006`. |
| `IKM ... Slowly Changing Dimension` | `snapshots/<folder>/snp_<target>.sql` draft | `ODI-GEN-003` ERROR until the column roles are recorded in `scd2_targets`; then input table, snapshot and a view in the ODI layout (`ODI-GEN-015`). |
| No IKM, several IKMs, or an unknown IKM | `materialized='table'` + review blocker | `ODI-GEN-011`. |
| `CKM` (`FLOW_CONTROL` / `STATIC_CONTROL`) | `models.yml` / `_sources.yml` tests + `contract.enforced` | Maps `PK`/`AK`/`UK` -> `unique`/`not_null`/`dbt_utils.unique_combination_of_columns`, `ColMandatory=1` -> `not_null`, `SnpJoin` FKs -> `relationships` (singular `tests/fk_*.sql` for composite FKs), and `SnpCond` / CKM check conditions -> `dbt_utils.expression_is_true`. `FLOW_CONTROL=true` diverts bad rows to `E$` tables in ODI: review blocker until listed in `flow_control_acknowledged`. |
| `LKM` (`File to SQL`, `SQOOP`, `Hive-HBase`) | `offload/*.yml` + `sources.yml` | Decouples extraction ("E") via `dlt`/`Spark`/`Apache Hop` (`ODI-ANA-003`). |
| `JKM` (`JOURNALIZED_DATA_ONLY=true`) | `offload/*_cdc.yml` + `incremental` | Decouples CDC capture via Debezium/Airbyte CDC (`ODI-ANA-003`). |
| User Procedure / Custom `JYTHON`/`OS`/`GROOVY` | `OFFLOAD_ETL` / Airflow Operator | Fails loud (`ODI-GEN-001`). |

## Logical `SnpMapComp` -> SQL Lowering

| Tier | ODI `TypeName` | SQL Pattern |
| :--- | :--- | :--- |
| **Tier 1** | `DATASTORE` | `{{ source(...) }}` (source) or frozen final `SELECT` (target) |
| **Tier 1** | `DATASET` | Output of its single member sink (12c `IOwnerMapComp`); several unjoined members -> `ODI-GEN-007` |
| **Tier 1** | `JOIN` | Inputs ordered by connector point; type from `JOIN_TYPE` or join flags; no condition (except `CROSS`), unknown type, natural join, or outer join with more than 2 inputs -> `ODI-GEN-007` |
| **Tier 1** | `FILTER` / `SORTER` | `WHERE` (missing condition -> `ODI-GEN-007`); `ORDER BY` is dropped (row order has no meaning in a relation) |
| **Tier 1** | `EXPRESSION` / `DISTINCT` | Projected `SELECT` / `SELECT DISTINCT` of the component's own attributes |
| **Tier 1** | `AGGREGATE` | `GROUP BY` from `grp_func` (`YES`, or `AUTO` without an aggregate function) + `HAVING`; ungrouped non-aggregate -> `ODI-GEN-002`; manual group-by -> `ODI-GEN-007` |
| **Tier 1** | `LOOKUP` | `MULTIPLE_MATCH_ROWS` "all rows" -> join; any other policy needs `lookup_tiebreakers` (one row per driver row via `row_number()`), else `ODI-GEN-004`. `NO_MATCH_ROWS` default/NULL -> left join, no-row/reject -> inner join, default values -> `ODI-GEN-007` |
| **Tier 1** | `SET` | Per-input attribute expressions aligned by name; operator from the connector point or `SET_OPERATION_TYPE`; missing -> `ODI-GEN-007` |
| **Tier 1** | `REUSABLEMAPPING` | Source-backed reusable mappings reused across 2+ mappings (or with `IS_FLATTEN=false`) -> one shared `int_rm_*` model referenced via `{{ ref(...) }}`; parameterized (`INPUTSIGNATURE`), single-caller, or `IS_FLATTEN=true` -> inlined CTEs with port bindings; unresolved, cyclic, or unsupported internal constructs fail closed (`ODI-GEN-006`/`ODI-GEN-007` + `TODO(odi2dbt)`) |
| **Blocked** | `SPLIT`, `SUBQUERY_FILTER`, `PIVOT`, `UNPIVOT`, `TABLE_FUNCTION`, and any unknown type | `ODI-GEN-007` + `TODO(odi2dbt)` placeholder; escalate to `HYBRID_LLM` or port by hand |
| **Blocked** | `DIMENSION`, `CUBE`, `FILE` as a target | `ODI-GEN-007`: not a plain table load |
| **Tier 3** | `FILE` | Decoupled `dlt` / `Apache Hop` offload (`ODI-ANA-003`) |

## Blocked attributes that a model does not read

ODI leaves an `EXPRESSION` attribute that nothing reads out of the SQL it generates.
When such an attribute cannot be converted, the model carries `NULL` for it, with a comment and an `ODI-GEN-016` note, instead of a blocker.
An attribute that a column, filter, join or any other component of the model reads still blocks, and so does every blocked attribute of a model that has another blocker.
Attributes inside a reusable mapping always block.

## Component property accounting

ODI exports a component property only when the designer set it, so every property that is present is a setting to honour.
Every property, and every connector-point property, of a Tier 1 transform component must be read by the converter or listed as safe to ignore, with the reason, in `src/odi2dbt/ingest/property_accounting.py`.
Any other property with a non-empty value blocks the component (`ODI-GEN-007`) and names the property.
`JOIN_SOURCE_ORDER` is safe only on an inner join; on an outer join it blocks.
Source and target datastores are not accounted here: their load and CDC settings come from the knowledge modules and the target load-strategy rules.
