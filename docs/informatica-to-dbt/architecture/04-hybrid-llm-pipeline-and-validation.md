# 04 - Hybrid LLM Pipeline (OpenAI-Compatible Gateway), Prompting, and Validation Architecture

This document is the single source of truth for air-gapped LLM refinement via an OpenAI-compatible LLM gateway (LiteLLM, vLLM, local Ollama, or Azure OpenAI), zero-egress security controls, YAML prompt specifications, 4-gate `dbt-core v1` + **Recce** validation, bounded auto-fix loops, and the canonical `INF-*` diagnostic taxonomy.

## Why Hybrid (Deterministic + LLM Gateway)

Adapting Lakebridge's tool-selection principle (`choosing_tools.mdx`):
- Deterministic lowering handles 100% of XML parsing, port lineage, hierarchy scaffolding, and straightforward SQL with zero token cost and full repeatability.
- LLM refinement via the configured gateway is reserved strictly for semantic redesign (`HIGH`/`VERY HIGH` mappings, stateful `LOCAL VARIABLE` windows, intricate `Update Strategy` / `Dynamic Lookup` patterns, and SQL overrides that fail `sqlglot` parsing).
- The LLM never receives raw multi-megabyte `POWERMART` XML; it receives a compact, pruned `MappingIR` (cutting prompt tokens by 75% to 90%).

## Air-Gapped OpenAI-Compatible LLM Gateway and Zero-Egress Controls

To enforce the air-gapped domestic boundary defined in [README.md](./README.md#canonical-target-platform-profile):

1. **OpenAI-Compatible LLM Gateway:**
   All headless LLM calls target an OpenAI-compatible HTTP endpoint (configured via `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_ALLOWED_HOSTS`, `LLM_CA_BUNDLE`, and `LLM_TIMEOUT_SECONDS`), supporting LiteLLM, vLLM, local Ollama, or Azure OpenAI routing to coding models such as `Qwen3-Coder`, `DeepSeek-Coder-V2`, or `gpt-4.1`.
2. **Fail-Closed Zero-Egress Guard (`egress_guard.py`):**
   Before any outbound HTTP request, the guard checks the endpoint against `allowed_api_hosts`. There is no default endpoint. The URL must use `https` (plain `http` only for loopback) and must not carry credentials. The host must match an allowlist entry exactly; wildcard, bare-name and unlisted private-IP entries are refused, and only loopback hosts are allowed without an entry.
   Requests to any non-allowlisted external host immediately raise `INF-SEC-001` (`ErrorKind.SECURITY`) and abort.
   Only a pre-approved, anonymized non-sovereign sandbox may pass `--allow-external-egress`, and only when the operator also set `LLM_ALLOW_EXTERNAL_EGRESS=1` in the environment; the flag alone is refused with exit code 2.
3. **Literal Redaction (on by default, `core/redaction.py`):**
   During IR pruning (`token_budget.py`), the shared `LiteralRedactor` masks every quoted literal that is data into reversible deterministic tokens (`__INF_LIT_001__`), and restores them locally after SQL emission.
   It keeps format masks, one-character flags, plain double-quoted identifiers and the names in Jinja `ref()`, `source()`, `var()` and `config()`; it masks comments that contain a quote, and credential and PII shapes (IP addresses, host names, validated TCKN, Luhn card numbers, IBANs, phone numbers, e-mail addresses, `IDENTIFIED BY`, `user/password@host` connect strings, API keys).
   The outbound check (`check_prompt_for_leaks`) runs the same scanner on every string of the `<ir_data>` payload and the shape check on the operator prompt, so it blocks with `INF-SEC-002` exactly what the redactor would still mask.
   `--no-redact-literals` needs the operator setting `LLM_ALLOW_UNREDACTED_PROMPTS=1`; even then, credential and PII shapes block the request (`INF-SEC-002`).
   `core/redaction.py` is identical in both skills.
   Restored values are export text, so `restore_for_dbt` writes each one with `escaping.jinja_text`: dbt prints it and runs none of it.
   Diagnostics, generated `TODO` comments, run logs and the ledger carry irreversibly scrubbed excerpts (`redact_secrets`).
4. **Export-Text Escaping (`INF-SEC-005`, #76, #77):**
   Every string from the export goes through one function of `core/escaping.py` (identical in both skills) for the position it is written into.
   Python string literals use `py_str` / `py_literal`, Airflow templated fields (`op_kwargs`, `bash_command`, a `FileSensor` `filepath`) use `airflow_literal`, `#` comments use `hash_comment` (which also breaks a PEP 263 coding cookie), dbt `--` comments use `sql_comment`, and dbt YAML uses `dbt_yaml_str` / `dbt_yaml_value`.
   `jinja_text` writes each `{` that would open `{{`, `{%` or `{#` as `{% raw %}{{% endraw %}`, so dbt prints the export text literally (proven by a real `dbt compile` in `tests/unit/test_issue76_77_injection.py`).
   A generated dbt file that carries this marker raises `INF-SEC-005` (ERROR): the mapping is blocked for review and its DAG fails closed; in a project file (sources, vars, selectors) it blocks every DAG of the run.
   The hybrid engine runs the same check on the files it accepts.
   A Python template (`*.py.j2`) refuses to render any multi-line value that skipped the escaping filters (`UnsafeTemplateValueError`).

## Multi-Stage Conversion and Validation Pipeline

Adapted from Lakebridge Switch's `analyze -> convert -> validate -> fix -> export` pipeline for air-gapped `dbt-core v1` execution:

```mermaid
flowchart TD
    ir["Pruned Mapping IR + Approved HierarchyProposal"] --> budget["1. Token Budget, Redaction, and Subgraph Check"]
    budget -->|"Under budget"| guard["2A. Zero-Egress Guard (LLM_ALLOWED_HOSTS Allowlist)"]
    budget -->|"Exceeds budget"| split["Decompose IR by Connected Branch / Maplet"]
    split --> guard

    guard --> prompt["2B. Assemble YAML Prompt + Few-Shots + Overrides"]
    prompt --> gen["3. Agent-Native or OpenAI-Compatible LLM Conversion"]
    gen --> parseCheck["4A. Jinja, YAML, and sqlglot Target Dialect Check"]
    parseCheck --> freezeCheck["4B. Schema-Freeze Column Contract Check"]
    freezeCheck --> dbtCheck["4C. dbt-core v1 parse / compile and Recce CI Check"]

    dbtCheck -->|"Pass"| export["6. Write Versioned dbt-core v1 + Cosmos Files to Ledger"]
    dbtCheck -->|"Errors and attempts < max_fix_attempts"| fix["5. Bounded Auto-Fix via LLM Gateway (Exact Errors + IR)"]
    fix --> parseCheck
    dbtCheck -->|"Errors and attempts exhausted"| escalate["6B. Mark PARTIAL / FAILED + Emit TODO Stub + Diagnostics"]
```

## Token Budgeting and Subgraph Chunking

Lakebridge Switch enforces a configurable per-file token cap (default `20,000` tokens) and skips oversized files.
To avoid skipping large Informatica mappings:
1. **Prune IR first:** Strip layout coordinates (`X`, `Y`), display widths, boilerplate `ERROR('transformation error')` output defaults, tracing levels, and unconnected ports.
2. **Count tokens accurately:** Estimate with `tiktoken` (`o200k_base`) or ~3.4 chars/token against `max_input_tokens` (default `16,000` tokens).
3. **Chunk topologically if still oversized:** Split the pruned IR at natural dbt intermediate boundaries (`Router`, `Union`, `Aggregator`, or multi-target fan-outs), passing exact upstream CTE output column contracts into each downstream chunk.

## Customizable YAML Prompt Specification

Modeled on Switch's `conversion_prompt_yaml`, all prompts live under `assets/prompts/` as version-controlled YAML:

```yaml
prompt_version: "1.1"
name: "informatica_to_dbt_v1_hybrid"
target_runtime: "dbt-core-v1"

system_message: |
  You are a senior analytics engineer converting an Informatica PowerCenter Mapping IR into idiomatic dbt-core v1 SQL.

  # Target Environment
  - Target SQL dialect: {target_dialect}
  - Approved Hierarchy Proposal: {proposal_summary}
  - Schema-Freeze Mode: {schema_freeze}

  # Mandatory Rules
  1. Follow the approved model names, layer paths, and materializations in the Hierarchy Proposal.
  2. Emit one clean CTE per logical transformation stage in topological order.
  3. Never invent columns, drop <TARGETFIELD> columns, or alter target granularity when schema_freeze is true.
  4. Preserve Informatica NULL semantics (filters drop NULL rows; Joiner Master Outer keeps all Detail rows).
  5. Use dbt macros `{{ source(...) }}` and `{{ ref(...) }}` for all table references.
  6. Never emit `-- TODO(inf2dbt)` or `/* TODO(inf2dbt) */` markers inside SQL (validate rejects them as INF-VAL-004); return complete SQL and report advisory notes in the JSON diagnostics array.
  7. Return valid JSON matching the ConversionPayload schema (files + diagnostics).

  {project_custom_guidelines}

few_shots:
  - name: "stateful_variable_port_to_window"
    role: "user"
    content: |
      IR snippet: Expression `exp_running_delta` has LOCAL VARIABLE ports evaluated top-to-bottom:
      1. v_diff = amount - v_prev_amount
      2. v_prev_amount = amount
      Output port: o_delta = v_diff (partitioned by account_id, ordered by txn_ts via upstream Sorter)
  - name: "stateful_variable_port_to_window"
    role: "assistant"
    content: |
      ```sql
      exp_running_delta as (
          select
              *,
              amount - lag(amount) over (
                  partition by account_id
                  order by txn_ts
              ) as o_delta
          from srt_account_txns
      )
      ```
```

### Execution Modes
1. **Agent-Native Mode (Interactive Skill):** The Python CLI emits the pruned IR, complexity diagnostics, and approved hierarchy in TOON format; the Antigravity agent performs the semantic refactoring directly and runs `inf2dbt validate`.
2. **Headless Air-Gapped Batch Mode (`hybrid-llm`):** The Python CLI calls the configured OpenAI-compatible gateway sequentially by default (`--concurrency 1`, configurable `> 1` via `ThreadPoolExecutor` for multi-mapping batches), and runs bounded auto-fix (`max_fix_attempts = 2`) across Gates 1-3 plus offline `dbt compile` when `dbt-core` v1 is installed.

## Four-Gate Validation Harness

| Gate | Tooling | What It Catches | Live Warehouse Needed? |
| :--- | :--- | :--- | :--- |
| **Gate 1: Jinja & YAML Parse** | `jinja2` + `pyyaml` + Pydantic | Broken `{{ ref() }}`/`{{ source() }}` tags, malformed `schema.yml`/`sources.yml`, invalid Cosmos DAG Python syntax (`ast.parse`), and any Jinja or dbt config (in `config()` or YAML) outside the read-only allowlists in `validate/jinja_allowlist.py` (`INF-VAL-005`). The offline renderer (`validate/dbt_jinja.py`) runs only in `jinja2.sandbox.ImmutableSandboxedEnvironment` and never renders a file, or loads a macro file, that failed the allowlist. | No |
| **Gate 2: Target SQL AST Parse** | `sqlglot.parse(sql, read=target_dialect)` | Target dialect syntax errors, untranslated Informatica tokens (`IIF`, `DECODE`, `ISNULL`, `:LKP`), invalid casts or windows. | No |
| **Gate 3: Schema-Freeze Contract** | Python AST projection extractor vs `<TARGETFIELD>` IR | Violations of the Schema-Freeze Rule ([01-end-to-end-architecture.md](./01-end-to-end-architecture.md#core-architectural-invariants)): missing/renamed target columns, type regressions, `SELECT *` ambiguity. | No |
| **Gate 4: `dbt-core v1` Compile & `Recce` CI** | `dbt parse`, `dbt compile` (`dbt-core v1`), **Recce** (`sqlglot` breaking-change & lineage diff), optional `dbt build --empty` / `EXPLAIN` | Broken DAG references, cyclic `ref()` graphs, invalid macro signatures, PR breaking changes, and adapter-level SQL errors. | `parse`/`compile`: No; `--empty`/`EXPLAIN`/`Recce` profiling: Yes |

When running offline without live source schemas, Gate 4 ignores expected `TABLE_OR_VIEW_NOT_FOUND` errors (mirroring Switch's `validate_sdp` rule) or materializes empty DuckDB stub tables directly from `_sources.yml` so full column-level type resolution runs offline.

## Bounded Auto-Fix Loop

When Gates 1 through 4 emit `ERROR` diagnostics:
1. Bundle the failing model file, originating `MappingIR` nodes, and exact `ConversionDiagnostic` records (code, line/column, compiler stderr).
2. Invoke `assets/prompts/fix_dbt_errors.yml` via the LLM gateway (or Agent-Native mode) up to `max_fix_attempts = 2` (set `0` to disable).
3. Re-run Gates 1 through 4 and log each attempt to `.inf2dbt/state.db`.
   The loop validates only the files this mapping generated, so project-wide problems (`packages.yml`, other mappings' files) never start an attempt; `validate` reports them.
4. If errors remain after `max_fix_attempts`, mark the mapping `PARTIAL` or `FAILED`, retain the annotated draft with `-- TODO(inf2dbt)` markers, and surface the diagnostic for human review.
5. If a gateway call fails (an API error, a redirect or a timeout), the run continues and the client does not retry.
   A failed first call keeps the deterministic draft; a failed fix call keeps the files of the last accepted reply.
   The mapping is `PARTIAL` with `INF-SEC-004`, which names only the exception type.

## Canonical Diagnostic Taxonomy (`INF-*`)

This table is the single source of truth for all diagnostic codes across the toolkit:

| Code | `ErrorKind` | Meaning |
| :--- | :--- | :--- |
| `INF-ING-001` | `INGESTION` | XML encoding fallback applied (e.g., `Windows-1252` / `cp1252`). |
| `INF-ING-002` | `INGESTION` | Missing `.par` / `.prm` parameter binding for `$$VAR` or `$DBConnection_*`. |
| `INF-ING-003` | `INGESTION` | Unresolved cross-folder `<SHORTCUT>` target. |
| `INF-ING-004` | `INGESTION` | Dormant mapping skipped via 12-month execution log audit (`SKIP_DORMANT`). |
| `INF-ANA-001` | `ANALYSIS` | Pruned IR exceeded `max_input_tokens` and was topologically chunked. |
| `INF-ANA-002` | `ANALYSIS` | Conflicting session overrides detected across multiple sessions calling one mapping. |
| `INF-ANA-003` | `ANALYSIS` | Non-SQL / fixed-width / CDR mapping routed to `OFFLOAD_ETL` (`Apache Hop` / Spark). |
| `INF-PRS-001` | `PARSING` | `sqlglot` parse error on Source Qualifier or Lookup SQL override. |
| `INF-PRS-002` | `PARSING` | Unrecognized Informatica expression function or syntax. |
| `INF-GEN-001` | `GENERATION` | Unsupported transformation (`Java`, `Custom`, side-effect `Stored Procedure`). |
| `INF-GEN-002` | `GENERATION` | Non-grouped Aggregator pass-through port ambiguity (requires explicit aggregation confirmation). |
| `INF-GEN-003` | `GENERATION` | Stateful prior-row `LOCAL VARIABLE` escalated to hybrid LLM window refactor. |
| `INF-GEN-004` | `GENERATION` | Multi-match Lookup (`Use Any Value`) non-deterministic row-drift hazard (requires tie-breaker). |
| `INF-GEN-005` | `GENERATION` | Shared/reusable Sequence Generator cross-pipeline key collision hazard. |
| `INF-VAL-001` | `VALIDATION` | Target dialect SQL syntax error or untranslated Informatica token. |
| `INF-VAL-002` | `VALIDATION` | Schema-freeze violation: missing, extra, or renamed `<TARGETFIELD>` column. |
| `INF-VAL-003` | `VALIDATION` | `dbt-core v1` `parse`/`compile` failure, Cosmos DAG AST error, or `Recce` breaking-change failure. |
| `INF-REC-001` | `RECONCILIATION` | Schema datatype mismatch between legacy target and dbt model. |
| `INF-REC-002` | `RECONCILIATION` | Row count or aggregate delta exceeds configured threshold. |
| `INF-REC-003` | `RECONCILIATION` | Row hash or keyed column value mismatch (`reladiff` / `dbt-audit-helper-ext`). |
| `INF-SEC-001` | `SECURITY` | Blocked LLM request to non-allowlisted external host (zero-egress guard). |
| `INF-SEC-002` | `SECURITY` | Unredacted sensitive literal detected in prompt payload. |
| `INF-SEC-004` | `SECURITY` | LLM request failed (API error, redirect or timeout); deterministic draft or last accepted files kept. |
| `INF-SEC-005` | `SECURITY` | Export text with Jinja delimiters reached a generated dbt file; it is written escaped and the mapping is blocked for review. |
