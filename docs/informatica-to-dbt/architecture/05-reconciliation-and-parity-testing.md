# 05 - Reconciliation and Data Parity Testing Architecture

This document is the single source of truth for Stage 5 (post-conversion parity verification, cross-dialect canonical column hashing, automated `dbt-core v1` test generation, and cutover sign-off gates).
Automated row-level parity depends directly on enforcing the Strict Schema-Freeze Rule ([01-end-to-end-architecture.md](./01-end-to-end-architecture.md#core-architectural-invariants)) throughout every migration wave.

## Four-Tier Progressive Reconciliation Model

Run reconciliation in progressive tiers so structural bugs fail in seconds before executing full-table row hashes:

| Tier | Mode | What Is Compared | When to Use |
| :--- | :--- | :--- | :--- |
| **Tier 1** | `schema` | Column names, nullability, and normalized logical datatypes (`INTEGER`, `DECIMAL(p,s)`, `VARCHAR`, `TIMESTAMP`). | First gate immediately after `dbt build --empty` or first `dbt run`. |
| **Tier 2** | `count` + `aggregates` | Total row counts, distinct key counts, null counts per column, and numeric aggregates (`MIN`, `MAX`, `SUM`, `AVG`, `STDDEV`) within tolerances. | Fast check on billion-row fact and CDR tables prior to row hashing. |
| **Tier 3** | `row` (keyless hash) | Canonical row-level cryptographic hash (`SHA-256` or `MD5`) across selected columns compared as multisets. | Tables without a clean primary key or quick full-row parity sweeps. |
| **Tier 4** | `data` (keyed diff) | Full outer join on `join_columns` comparing row hashes first, then sampling exact per-column value diffs on mismatched keys (capped at `sample_limit`). | Final cutover sign-off and root-cause debugging. |

## Cross-Dialect Canonical Column Serialization

Adapted from Lakebridge Reconcile (`column_transformer.py` and `hash_query.py`), comparing tables across different database engines (for example, legacy Informatica on Oracle or Teradata versus `dbt-core v1` on Spark, PostgreSQL, or Trino) produces false mismatches unless values serialize identically before hashing:

1. **Uniform NULL sentinel:** Replace every `NULL` with `'_null_recon_'` before concatenation so `(a, NULL)` and `(a, '')` never collide.
2. **Deterministic column ordering:** Sort all hashed columns by their **unnormalized, case-insensitive identifier name** (stripping `""`, `[]`, `` `` ``) before concatenating (preventing column-order drift when mappings rename or reorder ports, per Lakebridge issue #2195).
3. **Explicit delimiter separation:** Concatenate canonicalized columns with `|` (`CONCAT_WS('|', ...)`) so `('ab', 'c')` and `('a', 'bc')` never collide.
4. **Dialect-specific datatype normalization via `sqlglot` AST transforms:**

| Logical Type | Normalization Rule | Why It Matters |
| :--- | :--- | :--- |
| `CHAR` / `NCHAR` / `VARCHAR` | `COALESCE(TRIM(CAST(col AS VARCHAR)), '_null_recon_')` | Strips Oracle/Teradata fixed-width trailing spaces; exposes configurable Oracle empty-string-as-NULL toggle. |
| `DECIMAL` / `NUMERIC` / `FLOAT` | Fixed-scale formatting (`ROUND(col, scale)`); route floats to `threshold_columns` instead of exact hash | Prevents trailing-zero string diffs (`10.50` vs `10.5`) and IEEE-754 precision noise. |
| `DATE` | ISO-8601 `YYYY-MM-DD` | Eliminates locale-dependent date string formats. |
| `TIMESTAMP` / `TIMESTAMPTZ` | Normalize to UTC `YYYY-MM-DD HH24:MI:SS.FF6` with consistent fractional zero handling | Eliminates timezone offset and fractional precision padding diffs across engines. |
| `ARRAY` / `JSON` | Canonical JSON serialization and sorted array stringification (`SORT_ARRAY` / `ARRAY_SORT`) | Prevents unordered array or whitespace JSON diffs. |

5. **Declarative `reconcile_config.yml` overrides:** Supports `join_columns`, `drop_columns` (audit timestamps like `etl_load_ts`), `column_mapping`, `threshold_columns` (`abs_tol`, `pct_tol`), `source_filter`/`target_filter` partition windows, and `hash_expression_override` (for legacy engines like Teradata requiring a hash UDF).

## Air-Gapped Open-Source Execution Topologies

Because Datafold archived its open-source `data-diff` CLI in May 2024, this stack standardizes on **`dbt-audit-helper` + `infinitelambda/dbt-audit-helper-ext`**, **`Recce`**, and **`reladiff`** (actively maintained OSS fork of `data-diff`) alongside local **DuckDB** pushdown:

```mermaid
flowchart LR
    subgraph same["Mode A: Same Analytical Engine (Recommended)"]
        leg1["Legacy Schema: prod_infa.dim_party"] --> dbtAudit["dbt-audit-helper + infinitelambda/dbt-audit-helper-ext"]
        new1["dbt-core v1 Schema: dev_dbt.dim_party"] --> dbtAudit
        dbtAudit --> recce["Recce CI (Breaking-Change SQL + Lineage + Profile)"]
    end

    subgraph cross["Mode B: Cross-Engine Federation (reladiff / Local DuckDB)"]
        leg2["Legacy DB (Oracle / Teradata / MSSQL)"] -->|"Pushed-Down Hash + Agg Query"| engine["reladiff CLI / Local DuckDB Reconciler"]
        new2["Target DB (Spark / Postgres / Trino / Oracle)"] -->|"Pushed-Down Hash + Agg Query"| engine
        engine --> diff["Keyed Hash Join + Sampled Column Diff"]
    end
```

- **Mode A (Same Engine):** Executes in-warehouse via pre-vendored `infinitelambda/dbt-audit-helper-ext` macros (designed specifically for staging/intermediate/mart Informatica-to-dbt validation) paired with **Recce** in internal CI pipelines.
- **Mode B - Oracle Exadata 19c Pushdown (`--engine oracle`, Recommended for Billion-Row Tables):** Executes all four tiers entirely inside Oracle Exadata 19c via `ALL_TAB_COLUMNS`, partition-pruned `COUNT`/`SUM`/`MIN`/`MAX`, in-database `STANDARD_HASH` (`SHA256`/`MD5`) or `ORA_HASH` multiset `FULL OUTER JOIN`, and partition-pruned keyed `FULL OUTER JOIN` with optional `/*+ PARALLEL(n) */` hints (`--parallel`).
  Zero bulk rows cross the network (1 summary row on Tier 3 pass; at most `sample_limit` rows on diffs), and `--partition-key` / `--partition-window` / `--partition-step` execute wide 7-to-14-day dual runs one sargable half-open partition slice at a time (`"CALL_DT" >= DATE '...' AND "CALL_DT" < DATE '...'`) to keep Exadata Storage Indexes active and PGA/TEMP bounded.
- **Mode B - Cross-Engine / Local CI (`--engine reladiff` / `--engine duckdb`):** Uses **`reladiff`** for bisection-based cross-database value diffs, or local **DuckDB** pushdown for offline fixture/CI parity tests and small sampled extracts (never pull billion-row Exadata tables into DuckDB).
- **Capacity Planning Note:** Dual-run parity checks execute real queries across production partitions on both legacy and target engines; budget explicitly for temporary parallel compute overhead inside a dedicated Oracle Resource Manager consumer group during migration waves.

## Automated `dbt-core v1` Test and Contract Generation

During code generation, PowerCenter XML metadata lowers automatically into native `dbt-core v1` tests and enforced model contracts in `_models.yml`:

| Informatica XML Metadata | Generated `dbt-core v1` Test / Contract |
| :--- | :--- |
| `<TARGETFIELD KEYTYPE="PRIMARY KEY">` | `unique` + `not_null` (or `dbt_utils.unique_combination_of_columns` for composite keys) |
| `<TARGETFIELD NULLABLE="NOTNULL">` | `not_null` |
| `<TARGETFIELD>` names & datatypes | `contract: { enforced: true }` enforcing the Schema-Freeze contract at runtime |
| `Router` with `DEFAULT1` reject branch | Singular test asserting zero unexpected rows in the quarantine/reject model |
| Critical `Filter` domain predicates | `accepted_values` tests documented from filter literals |

## Evidence Binding and Fail-Closed Comparisons (#74)

A reconcile run proves parity only when it compared real rows of two different relations under a reviewed config.
The runner enforces this in four places:

1. **Zero-row comparisons are `NOT_RUN`:** After a tier's verdict is final (after all partition slices merge), a passing `count`, `row`, or `data` tier that compared zero rows on both sides becomes `NOT_RUN` with `INF-REC-005`.
   Empty tables, a `1 = 0` filter, and an empty partition window cannot pass.
   A table that must be empty declares `expected_empty: true` with `expected_empty_reason`, and the declaration is recorded with the run.
2. **Self-compare detection:** `reconcile/relation_identity.py` resolves both table names through the engine catalog (DuckDB `duckdb_tables`/`duckdb_views`/`duckdb_databases`, Oracle `ALL_OBJECTS`/`ALL_SYNONYMS`/`ALL_VIEWS`/`ALL_MVIEWS`) and follows view SQL up to 8 levels.
   The same object under two names, or a view that reads the other side, is rejected with `INF-REC-004`.
   One relation with filters that differ after `sqlglot` simplification is allowed and recorded as a `same_relation` evidence limit.
   Other engines, database links, unparsable view SQL, copies made by other jobs, and equivalent but differently written filters stay undetectable; `references/reconcile-config.md` lists them.
3. **Evidence and config binding:** Each run stores the canonical config content (parsed YAML as sorted JSON, with DSN and URI credentials removed) and its SHA-256 in the `reconcile_configs` ledger table, and stores every option that narrows the comparison (filters, window, tolerances with reasons, and so on) with each tier row.
   `StateLedger.reconcile_config_hash(run_id)` and `StateLedger.reconcile_run_config(run_id)` return them for sign-off.
4. **Distinct dual-run cycles:** `inf2dbt reconcile --cycle-id <business date or batch id>` or the compared partition window identifies the cycle a run stands for, and the Tier 2 aggregates of both sides form a data fingerprint.
   `consecutive_passing_cycles` counts, in the newest unbroken series of fully passing runs, only runs that share no cycle id, window, or fingerprint with a newer run; a run with neither id nor window counts as no cycle (`INF-REC-006`).
   The required count is the reviewed `dual_run_cycles_required` of the latest run's config (default 2); `signoff --required-cycles` and `signoff --config` can only raise it.

Tolerances are bounded at load: `abs_tol` and `pct_tol` must be finite and not negative, every `pct_tol` must be at most the suite's reviewed `max_pct_tol` (default 1%, ceiling 10%), and a non-zero `abs_tol` needs a `reason`.

## Cutover Sign-Off Gate Criteria

A converted mapping advances from `CONVERTED` to `VERIFIED` in `.inf2dbt/state.db` only when all five gates pass and a person signs the sign-off request:
1. `dbt compile`, `dbt test`, Airflow/Cosmos DAG validation, and **Recce** PR checks pass with zero errors.
2. Tier 1 (`schema`) reports zero unmapped or lossy-truncation mismatches (`INF-REC-001`).
3. Tier 2 (`count` + `aggregates`) matches within configured thresholds (`INF-REC-002`).
4. Tier 3 (`row`) or Tier 4 (`data` via `reladiff` / `dbt-audit-helper-ext`) reports `0` mismatched keys on non-excluded columns (`INF-REC-003`).
5. **Dual-Run Window:** Standard marts pass at least 2 distinct consecutive batch cycles (each recorded with `--cycle-id` or a partition window) (including an incremental run), while **revenue-critical billing, financial, interconnect, and CDR domains** pass a full **7 to 14 day consecutive billing/weekly cycle** dual-run window before zero-downtime view-swap cutover and Control-M repointing.

The sign-off is bound to the code that ships:

- The conversion must come from a proposal approved with a verified SSH signature (namespace `2dbt-approval`); a conversion without one is never eligible.
- The latest `validate --dbt-compile` run on the conversion's dbt dir must be newer than the conversion and must have seen the same file hashes.
- Only `reconcile --dbt-dir` runs newer than the conversion count toward the dual-run window, and they must all have seen the same file hashes and one canonical reconcile config hash (the SHA-256 stored per run in `reconcile_configs`).
- `inf2dbt signoff` writes a manifest (every emitted file hash, the dbt dir, the dialect, the reconcile config SHA-256 and where the config content is stored, and the conversion, validate and reconcile run ids) and shows the config SHA-256 and storage location in its output; a person signs it (namespace `2dbt-signoff`), and the signer must not be the approver unless the operator's policy allows it.
- A `VERIFIED` model returns to `INVALIDATED` (and its conversion to `CONVERTED`) when any file in the manifest changes, the stored reconcile config of a signed run changes, a later reconcile or validate fails, the model is converted again, the signer's key is removed from `allowed_signers`, or the decision ledger's hash chain breaks.
- `validate` fails (`INF-VAL-007`) when a generated file no longer matches its `inf2dbt-hash` header.
