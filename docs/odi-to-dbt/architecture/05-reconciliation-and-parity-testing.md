# 05 - Reconciliation and Data Parity Testing Architecture

This document defines the hardened 4-tier cross-dialect parity engine (`odi2dbt reconcile`) comparing legacy ODI 12c target tables against newly generated `dbt-core v1` models and snapshots.
Every correctness invariant below is designed in from Day 1 to prevent false-positive passes, binary floating-point drift, and hash-delimiter collisions.

## Four-Tier Progressive Reconciliation Model

Reconciliation executes in four progressive tiers; **Tier 1 (`schema`) is a mandatory gatekeeper** for all downstream tiers:

| Tier | Name | Checks Performed | Failure Diagnostic |
| :--- | :--- | :--- | :--- |
| **Tier 1** | `schema` | Exact normalized column-name parity (after applying optional `column_mapping` renames) and logical datatype family compatibility (`INTEGER`/`DECIMAL`, `VARCHAR`/`CHAR`, `DATE`, `TIMESTAMP`, `BOOLEAN`). | `ODI-REC-001` |
| **Tier 2** | `count` | Exact row-count parity plus per-column numeric `SUM`/`MIN`/`MAX`/`NULL_COUNT` aggregate parity within configured absolute (`abs_tol`) or percentage (`pct_tol`) thresholds. | `ODI-REC-002` |
| **Tier 3** | `row` | Canonicalized per-row cryptographic hash (`MD5` / `SHA256`) set difference (`EXCEPT ALL` / multiset count comparison) detecting row-level value drift and duplicate-row drift. | `ODI-REC-003` |
| **Tier 4** | `data` | Keyed cell-by-cell diff on `join_columns` (using `NULL`-safe `IS NOT DISTINCT FROM` joins), returning deterministically ordered mismatch samples (capped by `sample_limit`) alongside the **uncapped true mismatch count**. | `ODI-REC-003` |

### Strict Gate and Verdict Semantics

1. **No False-Positive `passed`:** `ReconcileSuiteResult.passed` is `True` **if and only if** `len(tier_results) > 0` AND every result has `verdict == "PASS"` (never `FAIL` and never `NOT_RUN`).
   An empty suite (`tables=[]`) returns `passed = False`.
2. **Schema Gate Enforcement:** Even when a user requests a single downstream tier (`--tier count`, `--tier row`, or `--tier data`), the runner executes Tier 1 (`schema`) first.
   If Tier 1 fails, Tier 1 is recorded as `FAIL` (`ODI-REC-001`), and every requested downstream tier is explicitly recorded as `NOT_RUN` (never silently omitted), ensuring `passed = False`.
3. **Honest `NOT_RUN` for Code-Generation-Only Modes:** Mode A (`audit-helper` macro/test file generation without live warehouse execution) and unavailable `reladiff` connections record `verdict = "NOT_RUN"` rather than `PASS`.

## Hardened Cross-Dialect Canonical Column Serialization

Before computing Tier 3 row hashes or Tier 4 keyed diffs across heterogeneous dialects (`oracle`, `teradata`, `postgres`, `spark`, `trino`, `tsql`, `duckdb`), `reconcile/canonicalizer.py` applies strict, collision-free per-column canonicalization:

1. **Injection-Proof NULL vs Value Framing:**
   Every column expression is serialized with an explicit tag and escaped delimiter/escape characters:
   - `NULL` -> literal `'N'`
   - Non-null value `v` -> `'V:' || REPLACE(REPLACE(v, '\', '\\'), '|', '\|')`
   - Columns are joined in deterministic sorted logical-name order (after `column_mapping` normalization) using `'|'`.
   - As a result, literal string values containing `'|'`, `'\'`, or `'_null_recon_'` can **never** collide with `NULL` or adjacent column boundaries.
2. **Exact Decimal Canonicalization (Zero Binary Float Drift):**
   - All numeric types (`INTEGER`, `BIGINT`, `NUMBER`, `NUMERIC`, `DECIMAL`) are cast to exact fixed-point `DECIMAL(38, <scale>)` (never `DOUBLE` / `FLOAT`), preserving >15-digit financial precision and exact half-up/decimal rounding.
   - Normalize `-0.0` to `0` (`CASE WHEN col = 0 THEN CAST(0 AS DECIMAL(38, <scale>)) ELSE ...`) and strip insignificant trailing fractional zeros so `INT 5`, `DECIMAL(18,2) 5.00`, and `-0.00` hash identically (`'5'`, `'0'`).
3. **Whitespace & String Fidelity:**
   - `VARCHAR` / `NVARCHAR` / `TEXT` columns **preserve** leading and trailing whitespace (no silent `TRIM()` masking real padding bugs).
   - Fixed-width `CHAR` / `NCHAR` columns apply `RTRIM()` only so Oracle/Teradata `CHAR(10)` matches target `VARCHAR` cleanly.
4. **Boolean, Date, and Timestamp Normalization:**
   - `BOOLEAN`: `CASE WHEN col IS NULL THEN 'N' WHEN col THEN 'V:true' ELSE 'V:false' END` (`NULL` is strictly distinct from `false`).
   - `DATE`: ISO-8601 `YYYY-MM-DD`.
   - `TIMESTAMP`: Converted to UTC and formatted as ISO-8601 `YYYY-MM-DD HH:MM:SS.ffffff`.
5. **Threshold Tolerance Semantics (`abs_tol` / `pct_tol`):**
   - Numeric columns configured with tolerances are compared via `ABS(s - t) <= abs_tol` (and `(ABS(s - t) / ABS(s)) * 100.0 <= pct_tol` when `pct_tol` is set, where `pct_tol=1.0` means 1%, matching `inf2dbt`).
   - `NULL` vs `0` is **always** treated as a mismatch even when a numeric tolerance is configured.
6. **Stable Column Ordering Under Renames:**
   - When `column_mapping` maps legacy column `OLD_COL` -> target column `new_col`, both sides sort by the unified logical target column name so renaming never reorders the hash payload.

## Air-Gapped Open-Source Execution Topologies

`odi2dbt reconcile` supports two 100% air-gapped open-source execution modes:

- **Mode A - dbt Macro & Test Generation (`--engine audit-helper`):**
  Emits `dbt-audit-helper` and `infinitelambda/dbt-audit-helper-ext` macros and singular tests (`tests/reconcile/recon_<model>.sql`) into the target dbt project using vendored local packages (`vendor/dbt_packages/`).
  Reports `NOT_RUN` until executed via `dbt test --select tag:reconcile`.
- **Mode B - Direct Engine Pushdown (`--engine oracle`, `--engine duckdb`, or `--engine reladiff`):**
  - `oracle`: Executes all 4 canonical SQL tiers entirely inside Oracle Exadata 19c (`ALL_TAB_COLUMNS`, partition-pruned `COUNT`/`SUM`/`MIN`/`MAX`, in-database `STANDARD_HASH` (`SHA256`/`MD5`) or `ORA_HASH` multiset `FULL OUTER JOIN`, and Oracle-native keyed `FULL OUTER JOIN` with `FETCH FIRST N ROWS ONLY` and optional `/*+ PARALLEL(n) */` hints).
    Supports sargable half-open partition pruning (`partition_key`, `partition_window`, `source_filter`, `target_filter`) and sequential window slicing (`--partition-step day|hour|week|month`) for billion-row CDR and billing dual runs with zero bulk row transfer to DuckDB.
  - `duckdb`: Executes all 4 canonical SQL tiers directly in-process against local DuckDB databases (ideal for CI fixture parity tests and small sampled extracts; never pull billion-row Exadata tables into DuckDB).
  - `reladiff`: Executes cross-database bisection/hash pushdown between separate database instances when `reladiff` and target DB drivers are installed locally.

## Automated `dbt-core v1` Test and Contract Generation

During Stage 3 (`convert`), `odi2dbt` leverages ODI's rich repository constraints to generate baseline tests automatically:

- Target `SnpKey` (`ConsType='PK'` / `'UK'`) -> `unique` and `not_null` (or `dbt_utils.unique_combination_of_columns` for composite keys).
- Target `SnpKey` (`ConsType='FK'`) -> `relationships` test pointing to referenced model/source.
- Target `SnpCol` (`ColMandatory='1'`) -> `not_null` test + `contract: {enforced: true}` column metadata.
- `CKM` (`SnpCond`) expressions -> `dbt_utils.expression_is_true` tests.

## Evidence Binding and Fail-Closed Comparisons (#74)

A reconcile run proves parity only when it compared real rows of two different relations under a reviewed config.
The runner enforces this in four places:

1. **Zero-row comparisons are `NOT_RUN`:** After a tier's verdict is final (after all partition slices merge), a passing `count`, `row`, or `data` tier that compared zero rows on both sides becomes `NOT_RUN` with `ODI-REC-007`.
   Empty tables, a `1 = 0` filter, and an empty partition window cannot pass.
   A table that must be empty declares `expected_empty: true` with `expected_empty_reason`, and the declaration is recorded with the run.
2. **Self-compare detection:** `reconcile/relation_identity.py` resolves both table names through the engine catalog (DuckDB `duckdb_tables`/`duckdb_views`/`duckdb_databases`, Oracle `ALL_OBJECTS`/`ALL_SYNONYMS`/`ALL_VIEWS`/`ALL_MVIEWS`) and follows view SQL up to 8 levels.
   The same object under two names, or a view that reads the other side, is rejected with `ODI-REC-005`.
   One relation with filters that differ after `sqlglot` simplification is allowed and recorded as a `same_relation` evidence limit.
   Other engines, database links, unparsable view SQL, copies made by other jobs, and equivalent but differently written filters stay undetectable; `references/reconcile-config.md` lists them.
3. **Evidence and config binding:** Each run stores the canonical config content (parsed YAML as sorted JSON, with DSN and URI credentials removed) and its SHA-256 in the `reconcile_configs` ledger table, and stores every option that narrows the comparison (filters, window, tolerances with reasons, and so on) with each tier row.
   `StateLedger.reconcile_config_hash(run_id)` and `StateLedger.reconcile_run_config(run_id)` return them for sign-off.
4. **Distinct dual-run cycles:** `odi2dbt reconcile --cycle-id <business date or batch id>` or the compared partition window identifies the cycle a run stands for, and the Tier 2 aggregates of both sides form a data fingerprint.
   `consecutive_passing_cycles` counts, in the newest unbroken series of fully passing runs, only runs that share no cycle id, window, or fingerprint with a newer run; a run with neither id nor window counts as no cycle (`ODI-REC-008`).
   The required count is the reviewed `dual_run_cycles_required` of the latest run's config (default 2); `signoff --required-cycles` and `signoff --config` can only raise it.

Tolerances are bounded at load: `abs_tol` and `pct_tol` must be finite and not negative, every `pct_tol` must be at most the suite's reviewed `max_pct_tol` (default 1%, ceiling 10%), and a non-zero `abs_tol` needs a `reason`.

## Cutover Sign-Off Gate Criteria

An ODI mapping or single-mapping package is eligible for production cutover and ODI retirement only when:

1. **Zero Open Errors:** No unresolved `ERROR`-severity `ODI-*` diagnostics in `.odi2dbt/state.db`.
2. **4-Tier Parity Pass:** `schema`, `count`, `row`, and `data` all report `verdict = "PASS"` across `>= 3` distinct consecutive production dual-run cycles (each recorded with `--cycle-id` or a partition window) (including at least one month-end / incremental boundary cycle for `IKM` incremental and SCD2 snapshot models).
3. **Orchestration Verification:** Generated Airflow `astronomer-cosmos` DAG parses cleanly and completes a dry-run / shadow execution triggered by Control-M (or Airflow API) within SLA.

`odi2dbt signoff` records `VERIFIED` only when a person signs the sign-off request, and the sign-off is bound to the code that ships:

- The conversion must come from a proposal approved with a verified SSH signature (namespace `2dbt-approval`); a conversion without one is never eligible.
- The latest `validate --dbt-compile` run on the conversion's dbt dir must be newer than the conversion and must have seen the same file hashes.
- Only `reconcile --dbt-dir` runs newer than the conversion count toward the dual-run window, and they must all have seen the same file hashes and one canonical reconcile config hash (the SHA-256 stored per run in `reconcile_configs`).
- `odi2dbt signoff` writes a manifest (every emitted file hash, the dbt dir, the dialect, the reconcile config SHA-256 and where the config content is stored, and the conversion, validate and reconcile run ids) and shows the config SHA-256 and storage location in its output; a person signs it (namespace `2dbt-signoff`), and the signer must not be the approver unless the operator's policy allows it.
- A `VERIFIED` model returns to `INVALIDATED` (and its conversion to `CONVERTED`) when any file in the manifest changes, the stored reconcile config of a signed run changes, a later reconcile or validate fails, the model is converted again, the signer's key is removed from `allowed_signers`, or the decision ledger's hash chain breaks.
- `validate` fails (`ODI-VAL-009`) when a generated file no longer matches its `Content-SHA256` header.
