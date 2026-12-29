# 04 - Hybrid LLM Pipeline (OpenAI-Compatible Gateway), Prompting, and Validation Architecture

This document defines the air-gapped OpenAI-compatible LLM gateway (LiteLLM, vLLM, local Ollama, or Azure OpenAI) integration, fail-closed security guards, IR pruning and reversible redaction, versioned YAML prompt packs, 4-gate validation harness, bounded auto-fix loop, and canonical `ODI-*` diagnostic taxonomy.

## Why Hybrid (Deterministic + LLM Gateway)

Deterministic AST lowering handles `LOW` and `MEDIUM` ODI 12c mappings (`DATASTORE`, `DATASET`, `JOIN`, `FILTER`, `EXPRESSION`, `AGGREGATE`, `LOOKUP`, `SPLIT`, `SET`, standard `IKM`/`CKM`) with zero token cost and 100% repeatability.
However, real-world ODI estates include `TABLE_FUNCTION` mappings (such as `MAP Load Date Dim`), OLAP `DIMENSION`/`CUBE` components, `PIVOT`/`UNPIVOT`, complex SCD1+SCD2 `IKM` overrides, and custom `<%=odiRef...%>` substitution macros that benefit from targeted LLM refinement against the deterministic scaffold.
Combining deterministic structural generation with bounded LLM gateway refinement keeps target schemas frozen while delivering idiomatic `dbt-core v1` SQL.

## Air-Gapped OpenAI-Compatible LLM Gateway and Security Controls

All LLM traffic runs strictly inside the corporate network perimeter with zero public internet egress:

- **Endpoint Configuration:** Configured via environment variables or CLI flags: `LLM_API_BASE_URL` (for example `https://llm-gateway.example.internal/v1`, `http://127.0.0.1:11434/v1` for Ollama, or `https://my-resource.openai.azure.com/openai/v1` for Azure OpenAI), `LLM_API_KEY`, `LLM_MODEL` (for example `qwen3-coder`), `LLM_TIMEOUT_SECONDS`, and optional `LLM_CA_BUNDLE` (internal root CA PEM file).
- **TLS & Client Compatibility:** Uses `openai.OpenAI` with `openai.DefaultHttpxClient` and `ssl.create_default_context(cafile=ca_bundle)` so air-gapped corporate internal PKI certificates work cleanly with modern `openai` / `httpx` releases.
- **Fail-Closed Zero-Egress Guard (`ODI-SEC-001`):** Before any HTTP connection is opened, `egress_guard.py` parses the configured URL and blocks any host not listed verbatim in `--allowed-api-hosts` / `LLM_ALLOWED_HOSTS` (only loopback hosts are allowed without an explicit allowlist entry; wildcards, bare names, unlisted private IPs, and external SaaS hosts are refused).
  External SaaS hosts (`api.openai.com`, `api.anthropic.com`, `generativelanguage.googleapis.com`) are rejected with `ODI-SEC-001` unless `--allow-external-egress` is passed in a non-air-gapped dev sandbox and the operator also set `LLM_ALLOW_EXTERNAL_EGRESS=1` in the environment; the flag alone is refused with exit code 2.
- **Reversible Literal Redaction (`--redact-literals`, `ODI-SEC-002`, on by default):** The shared `LiteralRedactor` (`core/redaction.py`, identical in both skills) replaces every quoted literal that is data, every comment that contains a quote, and every credential or PII shape with deterministic tokens (`__ODI_LIT_001__`) before a prompt is sent, and restores them locally on the returned SQL before writing files.
  Format masks, one-character flags, plain double-quoted identifiers and the names in Jinja `ref()`, `source()`, `var()` and `config()` stay readable.
  Restored values are export text, so `restore_for_dbt` writes each one with `escaping.jinja_text`: dbt prints it and runs none of it.
  The outbound check (`check_prompt_for_leaks`) runs the same scanner on every string of each `<untrusted_data>` payload and the shape check on the operator prompt, so it blocks exactly what the redactor would still mask.
  `--no-redact-literals` needs the operator setting `LLM_ALLOW_UNREDACTED_PROMPTS=1`; even then, credential and PII shapes block the request.
  Diagnostics, generated `TODO` comments, run logs and the ledger carry irreversibly scrubbed excerpts (`redact_secrets`).
- **Path Containment Guard (`ODI-SEC-003`):** All emitted file paths (derived from untrusted XML mapping/table/package names) are sanitized, resolved, and verified to remain strictly inside the target `--dbt-dir` or `--airflow-dags-dir` root (blocking `../` traversal and symlink escapes).
- **Export-Text Escaping (`ODI-SEC-008`, #76, #77):** Every string from the export goes through one function of `core/escaping.py` (identical in both skills) for the position it is written into.
  Python string literals use `py_str` / `py_literal`, Airflow templated fields (`op_args`, `op_kwargs`) use `airflow_literal`, `#` comments use `hash_comment` (which also breaks a PEP 263 coding cookie), dbt `--` comments use `sql_comment`, and dbt YAML uses `dbt_yaml_str` / `dbt_yaml_value`.
  SQL text from the translator goes through `jinja_text` right after `sqlglot` generates it and before the generator's own Jinja (`{{ var(...) }}`, `{{ ref(...) }}`) is spliced in; names inside generator Jinja use `jinja_str`.
  `jinja_text` writes each `{` that would open `{{`, `{%` or `{#` as `{% raw %}{{% endraw %}`, so dbt prints the export text literally (proven by a real `dbt compile` in `tests/unit/test_issue76_77_injection.py`).
  A generated dbt file that carries this marker, or export text with Jinja delimiters bound for project YAML, raises `ODI-SEC-008` (ERROR): the mapping is blocked for review and its DAG fails closed.
  A Python template (`*.py.j2`) refuses to render any multi-line value that skipped the escaping filters (`UnsafeTemplateValueError`).

## Multi-Stage Conversion and Validation Pipeline

```mermaid
flowchart LR
    ir["Pruned MappingIR + Approved HierarchyProposal"] --> det["Deterministic Scaffold + sqlglot Lowering"]
    det -->|"LOW/MEDIUM + 0 escalations"| val["4-Gate Validation Harness"]
    det -->|"HIGH/VERY HIGH or ODI-PRS-003 / ODI-GEN-*"| redact["Optional Literal Redaction + Token Budget Check"]
    redact --> guard["Fail-Closed Zero-Egress Guard (ODI-SEC-001)"]
    guard --> llm["OpenAI-Compatible LLM Gateway (LiteLLM / vLLM / Ollama / Azure)"]
    llm --> unredact["Restore Redacted Literals + Provenance Header"]
    unredact --> val
    val -->|"Gate Failed & attempt < max_fix_attempts"| fix["Bounded Auto-Fix Prompt (max_fix_attempts=2)"]
    fix --> guard
    val -->|"All 4 Gates Pass"| done["Emit Validated dbt-core v1 + Cosmos Bundle"]
    val -->|"Exhausted Attempts"| escalate["Emit PARTIAL Bundle + Typed ODI-* Diagnostics"]
```

## Token Budgeting and Subgraph Chunking

Before invoking the LLM gateway, `analyze/token_budget.py` compacts the `MappingIR`:

1. Strip visual/layout metadata (`PosX`, `PosY`, `FirstUser`, `LastDate`, UI hints) while retaining `ComponentIR`, `AttributeIR`, `SnpMapExprRef`, `ConnectionIR`, `KnowledgeModuleIR`, and target `SnpCol` contracts.
2. Estimate input tokens (`chars / 3.5` conservative heuristic); if pruned IR exceeds `max_input_tokens` (default `12000`), `chunk_mapping_ir` records `ODI-ANA-001` (`INFO`) for `odi2dbt inspect`, while `--mode hybrid` fails closed (`ODI-SEC-007`) and keeps the deterministic draft rather than sending a partial IR slice (letting an LLM rewrite SQL from an incomplete component graph risks violating schema-freeze; split oversized mappings or raise `max_input_tokens` when needed).

## Customizable YAML Prompt Specification

Prompt packs live under `assets/prompts/` (and are packaged inside the offline wheel at `odi2dbt/_assets/prompts/`):

- `convert_hybrid.yml` - Refines deterministic dbt SQL scaffolds for `HIGH`/`VERY HIGH` ODI mappings (`TABLE_FUNCTION`, `PIVOT`, `DIMENSION`/`CUBE`, `odiRef` macros, custom IKM SCD1/SCD2 snapshots and incremental merge logic) while preserving exact target column contracts.
- `fix_dbt_errors.yml` - Repairs static `sqlglot`, `TODO(odi2dbt)` (`ODI-VAL-004`), Schema-Freeze (`ODI-VAL-002`), or `dbt-core v1` parse/compile (`ODI-VAL-003`) errors using exact compiler diagnostics.

Each YAML file defines `version`, `system_message`, `few_shots`, and `user_template`.

### Execution Modes

- `--mode deterministic` - Zero LLM calls; emits deterministic models and fails loud on Tier 2/3 constructs.
- `--mode hybrid` - Runs `assess_mapping` and the deterministic scaffold first; pure `DETERMINISTIC` mappings with zero SQL blockers make zero gateway calls. Mappings routed to `HYBRID_LLM` or carrying SQL-fixable blockers (`ODI-PRS-*`, `ODI-GEN-007` TODOs) escalate to the configured LLM gateway, recover to `CONVERTED` when accepted SQL clears all static/schema-freeze checks and no structural blockers remain, and run bounded auto-fix (`max_fix_attempts=2`) across static gates plus offline `dbt parse` / `dbt compile` when `dbt-core` v1 is installed.
- `--mode agent-native` - Writes the deterministic draft and emits structured TOON inspection bundles (`odi2dbt inspect`) so the interactive Antigravity agent can refine models directly without a secondary LLM hop.

## Four-Gate Validation Harness

Every converted artifact passes four sequential validation gates (`odi2dbt validate`):

1. **Gate 1 - Static & Structural Checks (`validate/static_validator.py`):**
   - Valid Jinja2 syntax across all `.sql` models, snapshots, and macros.
   - Only allowlisted, read-only dbt Jinja in models, snapshots, macros and YAML (`validate/jinja_allowlist.py`, `ODI-VAL-007`): `ref`, `source`, `var`, listed `config` keys, `is_incremental`, `this`, read-only `adapter` lookups, listed package macros and project macros.
   - Only allowlisted dbt config in `dbt_project.yml` and property YAML, the same keys as `config()` (no `grants`, `schema`, `database`, `alias`, hooks, `dispatch`, or test `store_failures`; `ODI-VAL-007`).
   - The offline renderer (`validate/dbt_jinja.py`) runs Jinja only in `jinja2.sandbox.ImmutableSandboxedEnvironment` and never renders a file that failed the allowlist: such a file is reported and skipped, so export text cannot run during `validate`.
   - Valid YAML schema for `dbt_project.yml`, `packages.yml`, `selectors.yml`, `_sources.yml`, and `_models.yml`.
   - Airflow DAG gate (`validate/dag_gate.py`) over the DAGs in `--dbt-dir` and in `--airflow-dags-dir` (where convert writes them when that flag is given): valid Python AST (`ast.parse()`, `ODI-VAL-003`), no DAG with the fail-closed guard of a blocked mapping, and no DAG without that guard for a mapping whose models still hold `TODO(odi2dbt)` placeholders (`ODI-VAL-008`).
   - Zero `TODO(odi2dbt)` placeholders (`ODI-VAL-004`). Convert leaves one for every `ERROR` that blocks a mapping (`convert/blocking.py`), in every mode, so a blocked mapping can never pass.
     `ODI-VAL-*` errors need no marker, because `validate` runs those gates again itself.
   - Zero leftover ODI tokens (`#PROJECT.`, `<%=odiRef`, `SNP_`, `@{R0}`) and clean `sqlglot` parseability in `--target-dialect` (`ODI-VAL-001`).
2. **Gate 2 - Schema-Freeze Column Contract (`validate/static_validator.py`):**
   - Extracts projected output columns of every mart model via `sqlglot` AST analysis and verifies exact 1:1 parity against legacy ODI target `SnpTable`/`SnpCol` names (`ODI-VAL-002`).
3. **Gate 3 - `dbt-core v1` Parse & Compile (`validate/dbt_validator.py`):**
   - Runs `dbt parse` and `dbt compile` in offline mode against `--dbt-dir`.
   - When `--offline-stubs` is enabled (air-gapped CI without warehouse connectivity), synthesizes an isolated temporary DuckDB profile with empty schema-accurate source tables from `MappingIR` so `dbt compile` validates every `{{ source() }}`, `{{ ref() }}`, and `{{ var() }}` edge cleanly (`ODI-VAL-003`).
   - dbt always gets an explicit `--profiles-dir`: the stub profile, or the operator's `--profiles-dir <dir>` for a non-production target.
     Without either, the gate is `NOT_RUN` (`ODI-VAL-005`), so dbt never falls back to `~/.dbt`, `DBT_PROFILES_DIR`, or `./profiles.yml`, which may point at production.
4. **Gate 4 - PR Impact & Breaking-Change Checks (`validate/recce_runner.py`):**
   - Integrates with **Recce** (`recce run` / `recce summary`) when baseline and target `manifest.json` artifacts exist, reporting lineage diffs and schema-breaking changes in TOON (`ODI-VAL-003`).

## Bounded Auto-Fix Loop

When Gates 1-3 fail in `--mode hybrid`, `llm_engine.py` invokes `fix_dbt_errors.yml` up to `max_fix_attempts = 2`:

- Feeds only the failing file(s), exact `ODI-VAL-*` diagnostic messages, and frozen target `<SnpCol>` schema back to the LLM gateway.
- Re-runs Gates 1-3 after each attempt.
- Starts an attempt only for `ERROR` diagnostics in this mapping's own models and snapshots, or for a problem without a file that regeneration can fix (a missing target model, marked `fixable_by_regeneration`).
  IR problems, such as a target without columns, never start an attempt.
  A `TODO(odi2dbt)` marker of a structural blocker (load strategy, keys, CDC: a code outside the SQL-fixable set) never starts an attempt either, because a person decides it.
  When an LLM reply removes the marker of an `ERROR` that stays, emit puts the marker back.
  Project-wide problems (`packages.yml`, shared YAML, other mappings' files) never start an attempt, because the LLM cannot change those files; `validate` reports them.
- Stops immediately on pass or marks the mapping `PARTIAL` with actionable `ODI-VAL-*` diagnostics if errors persist after attempt 2 (never loops unboundedly).

## Canonical Diagnostic Taxonomy (`ODI-*`)

| Code | `ErrorKind` | Meaning & Action |
| :--- | :--- | :--- |
| `ODI-ING-001` | `INGESTION` | Non-IANA XML encoding prolog normalized (e.g., `ISO8859_1` -> `ISO-8859-1`). |
| `ODI-ING-002` | `INGESTION` | Unbound ODI variable (`#PROJECT.VAR` / `#GLOBAL.VAR`) missing from `--vars` and `SnpVar` defaults. |
| `ODI-ING-003` | `INGESTION` | Unresolved `SnpMapRef` / `SnpFKXRef` external datastore, column, or reusable mapping reference. |
| `ODI-ING-004` | `INGESTION` | Dormant mapping skipped via 12-month `SNP_SESSION` execution log audit (`SKIP_DORMANT`). |
| `ODI-ING-005` | `INGESTION` | **Single-Mapping Package violation:** package XML contains `0` mappings, `>= 2` mapping steps, `>= 2` non-reusable mappings, or `>= 2` packages (fail loud). |
| `ODI-ING-006` | `INGESTION` | Incomplete ODI Plain Export detected (`0` `SnpMapComp` rows); re-export using ODI SmartExport. |
| `ODI-ANA-001` | `ANALYSIS` | Pruned IR exceeded `max_input_tokens` and was topologically chunked. |
| `ODI-ANA-002` | `ANALYSIS` | Multiple `SnpDeploymentSpec` definitions exist; default or step-referenced spec selected. |
| `ODI-ANA-003` | `ANALYSIS` | `FILE` datastore, cross-platform `LKM` (Sqoop/JDBC), or `JKM` CDC routed to `OFFLOAD_ETL`. |
| `ODI-ANA-004` | `ANALYSIS` | Single-mapping package contains non-mapping auxiliary steps (`StepType='V'/'T'/'O'`) emitted as hooks or companion Airflow tasks. |
| `ODI-PRS-001` | `PARSING` | `sqlglot` parse error on ODI expression, join condition, filter, or SQL override. |
| `ODI-PRS-002` | `PARSING` | Unrecognized ODI expression function or technology-specific syntax. |
| `ODI-PRS-003` | `PARSING` | Unresolved ODI Substitution API call (`<%=odiRef...%>`) or `TABLE_FUNCTION` requiring hybrid refinement. |
| `ODI-GEN-001` | `GENERATION` | Unsupported non-SQL Knowledge Module / Procedure (`JYTHON`, `GROOVY`, `OS`, BeanShell). |
| `ODI-GEN-002` | `GENERATION` | Non-grouped `AGGREGATE` pass-through attribute ambiguity (requires explicit aggregation in `overrides.yml`). |
| `ODI-GEN-003` | `GENERATION` | An SCD Type 2 target needs the role of its columns in `overrides.yml` `scd2_targets`. |
| `ODI-GEN-004` | `GENERATION` | Multi-match `LOOKUP` (`MULTIPLE_MATCH_ROWS=ANY`) non-deterministic row-drift hazard (requires tie-breaker in `overrides.yml`). |
| `ODI-GEN-005` | `GENERATION` | Shared Oracle `SEQUENCE` (`NEXTVAL`) cross-pipeline surrogate key hazard (requires deterministic surrogate key or sequence strategy). |
| `ODI-GEN-006` | `GENERATION` | Incremental `IKM` (`Merge`/`Incremental Update`/`Append`) missing `unique_key` or incremental watermark predicate. |
| `ODI-VAL-001` | `VALIDATION` | Target dialect SQL syntax error or untranslated ODI token (`#VAR`, `odiRef`, `@{R0}`). |
| `ODI-VAL-002` | `VALIDATION` | Schema-freeze violation: missing, extra, or renamed target `SnpCol` column. |
| `ODI-VAL-003` | `VALIDATION` | `dbt-core v1` `parse`/`compile` failure, Cosmos DAG AST error, or `Recce` breaking-change alert. |
| `ODI-VAL-004` | `VALIDATION` | Unresolved `TODO(odi2dbt)` placeholder in a generated model or snapshot. |
| `ODI-VAL-008` | `VALIDATION` | Airflow DAG gate: a Cosmos DAG is fail-closed because convert blocked its mapping, or a mapping with `TODO(odi2dbt)` placeholders has a DAG without the guard. |
| `ODI-VAL-009` | `VALIDATION` | Generated file no longer matches its `Content-SHA256` header (edited after generation). |
| `ODI-REC-001` | `RECONCILIATION` | Schema column/datatype mismatch between legacy ODI target and dbt model. |
| `ODI-REC-002` | `RECONCILIATION` | Row count or aggregate delta exceeds configured threshold. |
| `ODI-REC-003` | `RECONCILIATION` | Row hash or keyed column value mismatch (`reladiff` / `dbt-audit-helper-ext` / DuckDB). |
| `ODI-SEC-001` | `SECURITY` | Blocked LLM request to non-allowlisted external host (zero-egress guard). |
| `ODI-SEC-002` | `SECURITY` | Unredacted sensitive literal detected in prompt payload. |
| `ODI-SEC-003` | `SECURITY` | Path traversal or symlink escape attempt blocked while emitting generated files. |
| `ODI-SEC-008` | `SECURITY` | Export text with Jinja delimiters reached a generated dbt file; it is written escaped and the mapping is blocked for review. |
