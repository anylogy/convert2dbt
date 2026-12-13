# `reconcile_config.yml` for inf2dbt

Read this when you prepare a declarative reconciliation suite for `inf2dbt reconcile --config reconcile_config.yml`.
Unknown keys and duplicate YAML keys are rejected with an error so typos never fail open.

## Top-level keys

| Key | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `engine` | `duckdb` \| `oracle` \| `reladiff` \| `audit-helper-ext` | `duckdb` | Reconciliation engine (overridden by `--engine`). Use `oracle` for production Oracle Exadata 19c in-database pushdown. |
| `tier` | `all` \| `schema` \| `count` \| `row` \| `data` | `all` | Progressive parity tier to execute (overridden by `--tier`). |
| `duckdb_path` | string \| null | `null` | Path to a local DuckDB database file for `--engine duckdb` (overridden by `--duckdb-path`). |
| `oracle_dsn` | string \| null | `null` | Oracle Exadata 19c EZConnect (`host:1521/service`) or TNS alias (overridden by `--oracle-dsn`, `$INF2DBT_ORACLE_DSN`, or `$ORACLE_DSN`). |
| `oracle_source_dsn` | string \| null | `null` | Optional separate Oracle DSN for legacy source tables when legacy and dbt schemas reside on different instances/PDBs. |
| `oracle_target_dsn` | string \| null | `null` | Optional separate Oracle DSN for dbt target tables. |
| `oracle_user` | string \| null | `null` | Oracle username (overridden by `$INF2DBT_ORACLE_USER` / `$ORACLE_USER`; omit when using Oracle Wallet external authentication). |
| `oracle_password_env` | string \| null | `null` | Environment variable name holding the Oracle password (defaults to `$INF2DBT_ORACLE_PASSWORD` then `$ORACLE_PASSWORD`; never store plaintext passwords in YAML or CLI argv). |
| `oracle_wallet_dir` | string \| null | `null` | Oracle Wallet / `TNS_ADMIN` directory for TLS/mTLS passwordless authentication. |
| `parallel_degree` | integer \| null | `null` | Default Oracle Exadata parallel query degree (`1`-`128`) emitted as `/*+ PARALLEL(n) */` (overridden by `--parallel`). |
| `partition_key` | string \| null | `null` | Default plain partition column name for sargable partition pruning (overridden per table or via `--partition-key`). |
| `partition_window` | object \| string \| null | `null` | Default half-open `[start, end)` partition range (`START..END`, single ISO date `YYYY-MM-DD`, or `{start, end, granularity, kind}`; overridden per table or via `--partition-window` and `--partition-step`). |
| `dual_run_cycles_required` | integer | `2` | Suite-level number of distinct passing dual-run cycles enforced by `signoff` (minimum `1`; see [Dual-run cycles](#dual-run-cycles)). |
| `max_pct_tol` | number | `1.0` | Reviewed upper bound, in percent, for every `pct_tol` in the suite (`0` to `10`). A larger `pct_tol` fails when the config loads. |
| `tables` | list of table specs | `[]` | One entry per legacy target vs dbt model pair. |

## Per-table keys (`tables[]`)

| Key | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `model_name` | string (required) | - | dbt model name recorded in `.inf2dbt/state.db` and checked by `signoff`. |
| `source_table` | string (required) | - | Legacy target table (`[catalog.][schema.]table`, plain identifier only). |
| `target_table` | string (required) | - | Migrated dbt table (`[catalog.][schema.]table`, plain identifier only). |
| `source_dialect` | string | `duckdb` | Dialect used to quote and filter `source_table` (defaults to `oracle` when running `--engine oracle` if omitted). |
| `target_dialect` | string | `duckdb` | Dialect used to quote and filter `target_table` (defaults to `oracle` when running `--engine oracle` if omitted). |
| `join_columns` | list of strings | `[]` | Primary or business key columns for Tier 4 keyed diffs and `reladiff`. |
| `drop_columns` | list of strings | `[]` | Columns excluded from comparison (for example audit timestamps agreed with the reviewer). Printed as evidence; dropping every compared column is rejected. |
| `column_mapping` | `{source_col: target_col}` | `{}` | Optional column rename mapping when legacy and dbt column names differ (applies to `partition_key` as well). |
| `threshold_columns` | `{col: {abs_tol, pct_tol, reason}}` | `{}` | Per-column numeric tolerances (both default to `null`; `pct_tol` is in percent where `1.0` means 1%). When both are set, both `abs_tol` and `pct_tol` must hold; when only one is set, only that tolerance applies; when neither is set, exact equality is required. See [Tolerance policy](#tolerance-policy). |
| `source_filter` | string \| null | `null` | Single boolean SQL predicate applied to `source_table` (no semicolons, comments, or subqueries). |
| `target_filter` | string \| null | `null` | Single boolean SQL predicate applied to `target_table`. |
| `partition_key` | string \| null | `null` | Plain partition column name (never wrapped in a SQL function so Oracle CBO partition pruning and Exadata Storage Indexes stay active). |
| `partition_window` | object \| string \| null | `null` | Half-open `[start, end)` range (`"2026-04-01..2026-04-08"`, `"2026-04-01"`, or `{start, end, granularity, kind}` where `granularity` is `none`, `hour`, `day`, `week`, or `month`). Requires `partition_key`. |
| `hash_algorithm` | `sha256` \| `md5` \| `ora_hash` | `sha256` | Row hash algorithm for Tier 3/4 parity (overridden by `--hash-algorithm`). `sha256` and `md5` emit Oracle `STANDARD_HASH`; `ora_hash` emits Oracle `ORA_HASH` (Oracle dialect only). |
| `hash_expression_override` | string \| null | `null` | Optional custom row-hash SQL expression of `{payload}`; see [`hash_expression_override`](#hash_expression_override). |
| `parallel_degree` | integer \| null | `null` | Per-table Oracle Exadata `/*+ PARALLEL(n) */` degree (`1`-`128`), overriding suite `parallel_degree`. |
| `sample_limit` | integer | `50` | Maximum mismatch sample rows collected per tier (keyed-HMAC masked unless `--show-sample-values`). |
| `oracle_empty_as_null` | boolean | `false` | Normalize empty strings to `NULL` to match Oracle semantics. |
| `dual_run_cycles_required` | integer | `2` | Per-table number of distinct passing dual-run cycles enforced by `signoff` (overrides suite default; minimum `1`). |
| `expected_empty` | boolean | `false` | Declare that the table must hold no rows (for example a reject table). Only then does a tier that compared zero rows on both sides pass. Needs `expected_empty_reason`. |
| `expected_empty_reason` | string \| null | `null` | Why an empty table is the correct result; printed and stored with each run. |
| `source_connection` | string \| null | `null` | Source database URI for `--engine reladiff` (written to a `0600` temp TOML file, never argv). |
| `target_connection` | string \| null | `null` | Target database URI for `--engine reladiff`. |

## Example (Oracle Exadata 19c partition-windowed dual run)

```yaml
engine: oracle
tier: all
oracle_dsn: exadata-scan.corp.internal:1521/DWHPRD
oracle_user: recon_ro
oracle_password_env: ORACLE_PASSWORD
parallel_degree: 8
dual_run_cycles_required: 7
tables:
  - model_name: fct_cdr_usage
    source_table: LEGACY_INFA.FCT_CDR_USAGE
    target_table: DBT_PROD.FCT_CDR_USAGE
    join_columns: [CDR_ID]
    partition_key: CALL_DT
    partition_window:
      start: "2026-04-01"
      end: "2026-04-08"
      granularity: day
    hash_algorithm: sha256
    threshold_columns:
      rated_amt:
        abs_tol: 0.01
        pct_tol: 0.5
        reason: legacy job rounds rated amounts to cents
    source_filter: "RECORD_STATUS = 'POSTED'"
    target_filter: "RECORD_STATUS = 'POSTED'"
    sample_limit: 50
```

Run one daily or multi-day window from the CLI (for example from Airflow or Control-M):

```bash
inf2dbt reconcile --config reconcile_config.yml --engine oracle \
  --oracle-dsn exadata-scan.corp.internal:1521/DWHPRD \
  --partition-key CALL_DT --partition-window 2026-04-01..2026-04-08 --partition-step day \
  --parallel 8 --hash-algorithm sha256 --tier all --format toon
```

## Example (Local DuckDB CI parity)

```yaml
engine: duckdb
tier: all
duckdb_path: ./parity.duckdb
tables:
  - model_name: dim_party
    source_table: legacy.dim_party
    target_table: main.dim_party
    join_columns: [party_id]
    threshold_columns:
      salary_amt:
        abs_tol: 0.01
        pct_tol: 0.5
        reason: legacy job rounds salaries to cents
    source_filter: "active_flag = 'Y'"
    target_filter: "active_flag = 'Y'"
    sample_limit: 25
```

## Oracle Exadata 19c Resource and Scaling Expectations

Do not pull billion-row Oracle Exadata tables into DuckDB.
When `--engine oracle` runs against one shared Exadata 19c database/PDB, all four tiers push down completely into Oracle SQL and return only metadata, aggregate scalars, 1-row hash diff summaries, and at most `sample_limit` mismatch rows over the network.

Actual wall-clock timings depend on Exadata hardware generation, HCC compression ratio, Storage Index selectivity, parallel degree (DOP), and PGA/TEMP sizing.
Baseline each tier on a single pilot partition before scheduling full 7-to-14-day dual-run windows.

| Tier | In-Database Oracle SQL Pushdown | Memory / TEMP Profile | Network Transfer | Recommended Usage at Billion-Row Scale |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1 (`schema`)** | `ALL_TAB_COLUMNS` catalog query | Negligible (metadata only) | O(columns) | Always runs first as a fast structural gate. |
| **Tier 2 (`count`)** | Partition-pruned `COUNT(*)`, null counts, `MIN`/`MAX`/`SUM`/`AVG` (`/*+ PARALLEL(n) */`) | Streaming Smart Scan (`O(1)` memory for aggregates; `COUNT(DISTINCT)` scales with distinct keys per slice) | 1 row per side per slice | Fast per-partition sanity gate before hashing. |
| **Tier 3 (`row`)** | Partition-pruned `STANDARD_HASH` (`SHA256`/`MD5`) or `ORA_HASH` `GROUP BY` + `FULL OUTER JOIN` | Hash-aggregation PGA/TEMP scales with distinct rows in **one partition slice** | 1 summary row on PASS; `<= sample_limit` rows on FAIL | Always pair with `partition_key` + `partition_window` (`granularity: day` or `hour`) so hash tables stay bounded per partition. |
| **Tier 4 (`data`)** | Partition-pruned duplicate-key check + keyed `FULL OUTER JOIN` + partition-pruned `FETCH FIRST` sample lookups | Hash-join PGA/TEMP scales with rows in **one partition slice** | `<= sample_limit` mismatched keys + sample lookup rows | Run per partition slice for cutover sign-off and root-cause column diffs. |

### Exadata 19c Operational Guidance

- **Keep partition predicates sargable:** Configure `partition_key` + `partition_window` so `inf2dbt` emits half-open range predicates (`"CALL_DT" >= DATE '2026-04-01' AND "CALL_DT" < DATE '2026-04-02'`).
  Never wrap the partition key in `TRUNC(...)` or `TO_CHAR(...)` inside `source_filter` or `target_filter`, because expressions on the partition key disable `PARTITION RANGE` pruning and Exadata Storage Index pruning.
- **Slice wide dual-run windows:** Use `granularity: day` (or `hour` for high-volume telecom CDR partitions) or `--partition-step day` so each query scans one partition at a time and keeps PGA/TEMP bounded while still recording one canonical per-tier verdict in `.inf2dbt/state.db` for `signoff`.
- **Choose `hash_algorithm` intentionally:** `sha256` (default) and `md5` use Oracle `STANDARD_HASH` and provide cryptographic collision resistance suitable for cutover sign-off.
  `ora_hash` uses Oracle's native 32-bit `ORA_HASH` for faster, lower-memory preliminary sweeps, but 32-bit hashes carry birthday-paradox collision risk at scale and should not be used alone for final cutover sign-off.
- **Size DOP and Resource Manager:** Set `parallel_degree` / `--parallel` (typically `4`-`16` per slice inside a dedicated Oracle Resource Manager consumer group) to trigger Direct Path Read and Exadata Smart Scan without starving production ETL or spilling PX servers into `TEMP`.
- **Wide tables (`VARCHAR2(4000)`):** Oracle concatenates canonicalized columns as `VARCHAR2(4000)` unless `MAX_STRING_SIZE=EXTENDED` (32767 bytes) is enabled; exclude wide uncompared audit/CLOB columns with `drop_columns` when row payloads approach the limit.
- **Driver and credentials:** Install `oracledb` (python-oracledb thin mode, or thick mode via `$ORACLE_CLIENT_LIB_DIR`) in the air-gapped Oracle runtime environment, and supply credentials via environment variables (`$ORACLE_USER`, `$ORACLE_PASSWORD`, `$ORACLE_DSN`) or Oracle Wallet (`$TNS_ADMIN`), never in YAML or CLI argv.

## Tolerance semantics

When both `abs_tol` and `pct_tol` are configured for a column, a numeric difference passes only if it satisfies both tolerances (`ABS(source - target) <= abs_tol` and `(ABS(source - target) / ABS(source)) * 100 <= pct_tol`).
When only one tolerance is set (and the other is omitted or `null`), only that tolerance is enforced.
When neither is set, exact numeric equality is required (numeric columns not listed in `threshold_columns` still use exact row hashing in Tiers 3-4 and `abs_tol: 0.0001` in Tier 2 aggregates).
When `pct_tol` is set and the source value is `0`, only an exact `0` target passes.
`NULL` compared to a number (including `0`) always fails.

## What each run records

`reconcile` stores the canonical content of the config file and its SHA-256 with the run (table `reconcile_configs` in the state ledger) and prints the hash as `config_sha256`.
The canonical content is the parsed YAML as JSON with sorted keys, so comments and key order do not change the hash, but every value does.
Passwords and credentials in DSNs and connection URIs are removed before the content is hashed and stored, so the ledger holds no secret and a password rotation does not change the hash.
Every option that narrows or weakens the comparison is printed as an `evidence` row (`model`, `kind`, `detail`) and stored with each tier row: filters, the partition window, dropped columns, tolerances with their reasons, a hash override, `ora_hash`, `expected_empty`, and a shared relation.

## Zero-row comparisons

A `count`, `row`, or `data` tier that compared zero rows on both sides is `NOT_RUN` with `INF-REC-005` (`ERROR`), because two empty sides always agree.
Empty tables, a filter such as `1 = 0`, and a partition window with no data all cause this.
The rule applies to the whole compared window, so one empty day inside a window that has rows still passes.
Set `expected_empty: true` with `expected_empty_reason` only for a table that must be empty (for example a reject table).
The declaration is printed as evidence and stored in the ledger, and a run that finds rows in such a table logs a `INF-REC-005` warning.

## Self-compare detection

`reconcile` rejects a comparison of a table with itself with `INF-REC-004` and records every requested tier as `NOT_RUN`.
It rejects the same name, the same object under another name (`main.t` and `t`, another letter case, an Oracle synonym), and a view or materialized view that reads the other side (nested up to 8 levels).
It asks the engine catalog: DuckDB `duckdb_tables`, `duckdb_views`, and `duckdb_databases`; Oracle `ALL_OBJECTS`, `ALL_SYNONYMS`, `ALL_VIEWS`, and `ALL_MVIEWS`.
One relation on both sides is allowed only when `source_filter` and `target_filter` differ after simplification (`1 = 1` counts as no filter); the run then records a `same_relation` evidence row.

These cases stay undetectable, so the reviewer must check the table names in the config:

- Engines other than DuckDB and Oracle (for example `reladiff` URIs).
- Objects reached through a database link, and view SQL that cannot be parsed.
- A target that holds a copy of the source made by another job, a function, or an external table, which the catalog does not show as a dependency.
- Filters that differ in text but select the same rows of one shared relation.
- A DuckDB in-memory database opened on two separate connections.

## Dual-run cycles

`signoff` needs `dual_run_cycles_required` (default 2) distinct passing dual-run cycles in the newest unbroken series of fully passing reconcile runs.
A cycle is one business date or batch window: pass `--cycle-id <business date or batch id>` (1 to 64 letters, digits, `.`, `_`, `:`, or `-`), or compare a partition window (`partition_window` or `--partition-window`).
A run without either counts as no cycle and logs `INF-REC-006` (`WARNING`).
Two passing runs are the same cycle when they share the cycle id (case-insensitive), the compared window (the whole window, not its slices), or the Tier 2 data fingerprint (row counts, null counts, and numeric `MIN`, `MAX`, and `SUM` of both sides).
So a rerun on the same date, the same window, or unchanged data counts once, and any failing run ends the series.
The requirement is `dual_run_cycles_required` from the reconcile config of the latest run, else 2; `signoff --required-cycles` and `signoff --config` can raise it but never lower it.
The ledger cannot prove that a new `--cycle-id` stands for a new business date when the data changed for another reason; the operator who passes `--cycle-id` vouches for it.

Example nightly dual-run step (one cycle per business date):

```bash
inf2dbt reconcile --config reconcile_config.yml --cycle-id 2026-04-07 --format toon
```

## Tolerance policy

`abs_tol` and `pct_tol` must be finite and not negative; other values fail when the config loads.
`pct_tol` is relative, so the suite bounds it with `max_pct_tol` (default `1.0` percent, at most `10`); raise `max_pct_tol` only after review.
`abs_tol` has no unit-free bound, so a non-zero `abs_tol` needs `reason` (for example `amounts are rounded to cents in the legacy job`).
Each tolerance and its reason are printed and stored as `evidence`, so the reviewer sees every value that may differ.

## `hash_expression_override`

The override must contain `{payload}` exactly once (the canonical row text); otherwise the config fails when it loads.
At run time it must be one SQL expression without `;`, comments, subqueries, or file, setting, or environment functions, and it must use `{payload}` as an expression, not inside a string literal.
`reconcile` then runs it on three different payloads; a constant, `NULL`, or repeated result is rejected with `INF-REC-004`, because every row would hash alike and differences would hide.

Pass `--out-dir <dir>` with `--engine audit-helper-ext` to write Mode A dbt analysis SQL files.
Set `INF2DBT_PII_HASH_KEY` if masked sample hashes must correlate across runs; otherwise a random per-process key is used.
