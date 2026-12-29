# 06 - Antigravity Skill Implementation Blueprint

This document is the single source of truth for building and packaging the `informatica-to-dbt` Antigravity skill: its directory structure, Python CLI surface (including `propose` and `convert`), Token-Oriented Object Notation (TOON) contracts, `SKILL.md` runbook, testing strategy, and phased build roadmap.
All platform assumptions follow [README.md](./README.md#canonical-target-platform-profile) (`dbt-core v1`, air-gapped on-premises, OSS Apache Airflow + `astronomer-cosmos`, and an OpenAI-compatible LLM gateway).

## Target Antigravity Skill Directory Layout

Place the skill in its own repository or under `.agents/skills/informatica-to-dbt/` (or `~/.gemini/config/skills/informatica-to-dbt/`):

```text
informatica-to-dbt/
├── SKILL.md                             # Concise agent runbook: Suggest -> Approve -> Create -> Validate -> Reconcile
├── pyproject.toml                       # uv / Python 3.11+ (lxml, sqlglot, pydantic, jinja2, duckdb, openai, reladiff, recce, toon-format)
├── scripts/
│   └── inf2dbt_cli.py                   # Unified CLI entry point invoked by the agent or CI
├── src/
│   └── inf2dbt/
│       ├── __init__.py
│       ├── models/
│       │   ├── ir.py                    # MappingIR, WorkflowIR, NodeIR, PortIR, ConnectorIR (Pydantic)
│       │   ├── proposal.py              # HierarchyProposal, ProposedModel (Pydantic)
│       │   ├── diagnostics.py           # ErrorKind, ErrorSeverity, ConversionDiagnostic, ConversionResult
│       │   └── config.py                # ProjectConfig, OverridesConfig, LlmGatewayConfig, ReconcileConfig
│       ├── ingest/
│       │   ├── xml_loader.py            # Encoding-safe lxml parser (Windows-1252/MS1252/UTF-8), DTD-safe
│       │   ├── param_parser.py          # Informatica .par / .prm file loader
│       │   ├── exec_log_loader.py       # Step 0 execution log loader (OPB_SESS_TASK_LOG) for dead-code pruning
│       │   ├── splitter.py              # Splits POWERMART XML into per-mapping/workflow IR units
│       │   └── normalizer.py            # Shortcut resolution, mapplet classification/inlining, session override merging
│       ├── analyze/
│       │   ├── graph.py                 # Topological sort, port lineage graph, fan-out & stateful-var detection
│       │   ├── fixed_width.py           # Split fixed-width sources: Oracle external table + field decoding
│       │   ├── complexity.py            # LOW/MEDIUM/HIGH/VERY HIGH scorer + OFFLOAD_ETL / SKIP_DORMANT router
│       │   └── token_budget.py          # IR pruner + literal redaction (core/redaction.py) + token counter + subgraph chunker
│       ├── propose/
│       │   └── hierarchy_planner.py     # Suggests staging/int/mart/snapshot/macro hierarchy + Airflow/Cosmos DAG plan
│       ├── convert/
│       │   ├── engine.py                # ConversionEngine Protocol
│       │   ├── egress_guard.py          # Fail-closed zero-egress allowlist enforcing LLM_ALLOWED_HOSTS / localhost
│       │   ├── expr_translator.py       # Informatica expression AST -> sqlglot -> target dialect
│       │   ├── deterministic.py         # Deterministic dbt-core v1 SQL + YAML + Apache Hop offload manifest generator
│       │   ├── llm_engine.py            # Hybrid LLM runner calling OpenAI-compatible gateway + bounded auto-fix
│       │   ├── cosmos_emitter.py        # Generates corporate OSS Apache Airflow DbtDag / DbtTaskGroup Python files
│       │   └── dbt_emitter.py           # EmittedFile writer with provenance headers and overwrite protection
│       ├── validate/
│       │   ├── static_validator.py      # Jinja + YAML + Cosmos AST + sqlglot + schema-freeze column contract checks
│       │   ├── dbt_validator.py         # dbt-core v1 parse / compile / DuckDB stub EXPLAIN harness
│       │   └── recce_runner.py          # Wrapper invoking Recce CI breaking-change SQL & lineage diff checks
│       ├── reconcile/
│       │   ├── canonicalizer.py         # Dialect-specific column transforms before hashing
│       │   ├── query_builder.py         # Schema, count, aggregate, row-hash, and keyed-diff SQL builders
│       │   ├── reladiff_adapter.py      # Wrapper around OSS reladiff for cross-DB value-level diffs
│       │   └── runner.py                # Mode A (dbt-audit-helper-ext) & Mode B (reladiff / DuckDB) executors
│       ├── state/
│       │   └── ledger.py                # Local SQLite / DuckDB state ledger (.inf2dbt/state.db)
│       └── output/
│           └── formatter.py             # TOON (default for agents), JSON, and Markdown tree formatters
├── assets/
│   ├── templates/                       # Jinja2 templates for dbt-core v1 SQL/YAML, Cosmos DAGs, Hop offload manifests
│   └── prompts/
│       ├── convert_hybrid.yml           # Switch-style system_message + few_shots for OpenAI-compatible gateway
│       ├── fix_dbt_errors.yml           # Bounded compiler-error fix prompt
│       └── refactor_stateful_vars.yml   # Specialized prompt for LOCAL VARIABLE -> window functions
├── references/
│   ├── transformation-matrix.md         # Compact reference loaded on demand by the agent
│   ├── expression-functions.md          # Informatica-to-target SQL function lookup
│   └── cosmos-dag-patterns.md           # Corporate Airflow + astronomer-cosmos air-gapped patterns
└── tests/
    ├── fixtures/
    │   └── informatica/                 # wf_m_employees_load.XML + Router/Joiner/Lookup/UpdateStrategy/FixedWidth XMLs
    ├── unit/                            # Parser, egress guard, hierarchy planner, cosmos emitter, canonicalizer tests
    └── integration/                     # End-to-end XML -> propose -> convert -> dbt-core v1 compile -> DuckDB parity tests
```

## Unified CLI Command Surface

Every step in `SKILL.md` maps to one idempotent subcommand supporting `--format toon|json|md`, `--fields col1,col2`, and `--state-db .inf2dbt/state.db`:

| Command | Purpose | Key Flags |
| :--- | :--- | :--- |
| `inf2dbt ingest` | Parse PowerCenter workflow XMLs, sniff encodings, resolve shortcuts/mapplets/sessions, bind execution logs, emit IRs. | `--input`, `--params`, `--exec-logs`, `--out-ir`, `--format toon` |
| `inf2dbt assess` | Score complexity, prune `DORMANT` mappings, route `OFFLOAD_ETL` jobs, and compute token budgets. | `--ir-dir`, `--max-tokens`, `--format toon`, `--fields` |
| `inf2dbt propose` | **Suggest** the target `dbt-core v1` model hierarchy (`staging`/`intermediate`/`marts`/`snapshots`/`macros`), `selectors.yml`, and Airflow/Cosmos DAG topology for review before creating files. | `--ir-dir`, `--workflow`, `--overrides`, `--out-proposal`, `--format toon\|md` |
| `inf2dbt inspect` | Return a pruned (and optionally literal-redacted) IR slice for one mapping or subgraph in Agent-Native Mode. | `--mapping`, `--prune`, `--redact-literals`, `--subgraph`, `--format toon` |
| `inf2dbt approve` | Write a proposal's approval request, then verify a person's SSH signature on it and record the approval. | `--proposal`, `--overrides`, `--ir-dir`, `--status APPROVED\|MODIFIED`, `--note` |
| `inf2dbt convert` | **Create** the approved `dbt-core v1` models, YAML contracts, `Apache Hop` offload manifests, and Airflow/Cosmos DAG files (deterministic + optional hybrid LLM). | `--proposal`, `--target-dialect`, `--dbt-dir`, `--airflow-dags-dir`, `--mode deterministic\|hybrid`, `--llm-base-url $LLM_API_BASE_URL`, `--llm-model`, `--schema-freeze true` |
| `inf2dbt validate` | Run Jinja/YAML/Cosmos AST/`sqlglot`/schema-freeze checks plus `dbt-core v1` `parse`/`compile` and optional **Recce** checks. | `--dbt-dir`, `--airflow-dags-dir`, `--ir-dir`, `--target-dialect`, `--offline-stubs` or `--profiles-dir`, `--recce` |
| `inf2dbt reconcile` | Execute 4-tier parity checks via `dbt-audit-helper-ext`, `reladiff`, or DuckDB pushdown. | `--config reconcile_config.yml`, `--engine audit-helper-ext\|reladiff\|duckdb`, `--tier all\|schema\|count\|row\|data` |
| `inf2dbt signoff` | Check the sign-off gates, write the sign-off manifest, then verify a person's SSH signature on it and record `VERIFIED`. | `--model`, `--wave`, `--config`, `--required-cycles`, `--note` |
| `inf2dbt status` | Query `.inf2dbt/state.db` for wave progress, open `INF-*` diagnostics, and dual-run sign-off status. | `--run-id`, `--severity ERROR\|WARNING`, `--format toon` |

## Agent-First TOON Output Contracts

All CLI commands emit compact TOON via `toon_format.encode()` by default so the agent inspects hundreds of mappings or proposed models without exhausting context.

Example `inf2dbt assess --ir-dir .inf2dbt/ir --format toon --fields mapping,activity,complexity,route,triggers`:

```toon
assessments[6]{mapping,activity,complexity,route,triggers}:
  m_employees_load,ACTIVE,MEDIUM,DETERMINISTIC,MULTI_TARGET
  m_dim_customer_scd2,ACTIVE,HIGH,HYBRID_LLM,UPDATE_STRATEGY|DYNAMIC_LOOKUP|MULTI_MATCH_ANY_VALUE
  m_stg_orders_clean,ACTIVE,LOW,DETERMINISTIC,-
  m_cdr_fixed_width_parse,ACTIVE,VERY_HIGH,OFFLOAD_ETL,FIXED_WIDTH_FLAT_FILE
  m_legacy_billing_calc,ACTIVE,VERY_HIGH,MANUAL_REDESIGN,JAVA_TRANSFORMATION|STORED_PROCEDURE
  m_2019_promo_archive,DORMANT,MEDIUM,SKIP_DORMANT,ZERO_RUNS_12M
```

Example `inf2dbt propose --ir-dir .inf2dbt/ir --workflow wf_m_employees_load --format toon`:

```toon
workflow: wf_m_employees_load
cosmos_dag: airflow/dags/dag_wf_m_employees_load.py
proposed_models[4]{layer,model_name,materialization,upstream_refs,rationale}:
  staging,stg_hr__employees,view,source:hr.employees,Source Qualifier SQ_Employees
  intermediate,int_employees_load__enriched,ephemeral,stg_hr__employees,Shared fan-out before dual Filter branches
  marts,dim_departments,table,int_employees_load__enriched,Aggregator AGGTRANS + exp_finalize target
  marts,dim_party,table,int_employees_load__enriched,Filter filter_2 + Exp_2 target
```

## Skill Execution Protocol (`SKILL.md` Behavioral Contract)

When invoked on an Informatica workflow XML folder, `SKILL.md` directs the Antigravity agent through a disciplined **Suggest -> Approve -> Create -> Validate -> Reconcile** workflow:

1. **Ingest and Assess First (Never Read Raw XML Directly):**
   Run `inf2dbt ingest` and `inf2dbt assess --format toon` to report active vs dormant counts, complexity distribution, and `OFFLOAD_ETL` candidates.
2. **Suggest the dbt Model Hierarchy and Cosmos DAG Plan:**
   Run `inf2dbt propose --format md` and present the suggested `staging`/`intermediate`/`marts`/`snapshots`/`macros` hierarchy, materializations, and Airflow/Cosmos DAG layout to the user.
   Wait for user approval or `overrides.yml` adjustments before creating files; the user signs the approval request that `inf2dbt approve` writes, because `convert` accepts only a signed approval.
3. **Create the Approved `dbt-core v1` Project and Cosmos DAGs:**
   Run `inf2dbt convert --proposal ... --mode deterministic` to materialize the approved dbt hierarchy, YAML contracts, offload manifests, and Airflow `DbtDag`/`DbtTaskGroup` files.
4. **Refine `HIGH` / Escalated Nodes (Agent-Native or Hybrid LLM):**
   For `HYBRID_LLM` mappings or `INF-PRS-*`/`INF-GEN-*` diagnostics, run `inf2dbt inspect --mapping <name> --prune --format toon` (or run headless `--mode hybrid` against the configured LLM gateway), load only the needed reference file from `references/`, and complete the SQL refactor.
5. **Validate and Reconcile:**
   Run `inf2dbt validate --recce --format toon` (fixing compiler errors up to 2 attempts; stopping to ask the user on ambiguous business rules like `INF-GEN-002` or `INF-GEN-004`).
   Run `inf2dbt reconcile --dbt-dir <dir>` and emit the parity sign-off summary; `inf2dbt signoff` prepares the sign-off manifest that the user signs.

## Testing Strategy

1. **Golden XML Fixture Suite:**
   Seed `tests/fixtures/informatica/` with `wf_m_employees_load.XML` (`Windows-1252`, multi-target fan-out, `Aggregator`, `Filter`, `Expression`) plus focused XMLs covering `Joiner` (Master vs Detail Outer), `Router` (`DEFAULT1`), `Lookup` (`Use First`/`Use Any`/Unconnected `:LKP`), `Update Strategy`, `Mapplet`/`Shortcut`/`Session` overrides, stateful `LOCAL VARIABLE`, and fixed-width offload detection.
2. **Executable Parity Tests via DuckDB:**
   Load golden CSV inputs into DuckDB, execute generated `dbt-core v1` models locally, and assert exact row-by-row output parity plus valid Python `ast.parse()` on generated Airflow/Cosmos DAGs.
3. **Security & Dialect Regression Tests:**
   Verify `egress_guard.py` blocks external SaaS URLs (`INF-SEC-001`) while permitting allowlisted gateway hosts, and snapshot-test `sqlglot` emission across on-premises dialects (Oracle, Teradata, Spark, PostgreSQL, DuckDB).
4. **Hybrid Mode Against Replayed Gateway Replies:**
   `tests/unit/test_gateway_replay.py` runs the real `HybridLlmEngine` client, egress request hook, prompt packs, redaction and reply checks with no network.
   Only the HTTP transport is replaced (`tests/unit/gateway_replay.py`); scripted replies live in `tests/unit/gateway_cassettes/*.yml`, and a request a cassette does not expect fails the test.
   The tests cover literal redaction and restoration, the fix loop, a host outside the allowlist, a redirect that is not followed, and a server error that is not retried and keeps the draft (`INF-SEC-004`).
   `test_gateway_recordings.py` replays replies recorded from the real gateway with `scripts/record_gateway_replies.py` and fails if a scripted reply no longer has the recorded format; see `references/airgap-deployment.md`.

## Phased Build Roadmap and Phase 0 Go/No-Go Gate

| Phase | Scope | Exit Criterion |
| :--- | :--- | :--- |
| **Phase 0: 4-Week Sovereign PoC** | Export a **stratified 50-mapping corpus** (Tier 1/2/3 + 12m execution logs); benchmark coding models (`Qwen3-Coder` / `DeepSeek`) on the internal LLM gateway; verify target warehouse adapter maturity on **`dbt-core v1`** and `astronomer-cosmos` (`ExecutionMode.LOCAL` + `LoadMode.DBT_MANIFEST`) in Airflow. | **Go/No-Go Gate:** `>= 80%` first-pass compilation accuracy on Tier 1/2, `100%` row-level parity (`reladiff` / `dbt-audit-helper-ext`) within `<= 2 hours` review per Tier 1/2 mapping, zero egress outside `LLM_ALLOWED_HOSTS`, and confirmed `Apache Hop` offload boundaries. |
| **Phase 1: Ingest, Dead-Code Audit, IR, and Assessment** | `xml_loader.py`, `param_parser.py`, `exec_log_loader.py`, `splitter.py`, `normalizer.py`, `complexity.py`, `ledger.py`, TOON CLI. | Ingests `wf_m_employees_load.XML` and repository dumps cleanly; prunes `DORMANT` mappings and emits complexity + `OFFLOAD_ETL` TOON tables. |
| **Phase 2: Hierarchy Suggester, `dbt-core v1` Codegen, & Cosmos Emitter** | `hierarchy_planner.py`, `expr_translator.py`, `deterministic.py`, `cosmos_emitter.py`, `dbt_emitter.py`, Jinja templates. | `inf2dbt propose` generates reviewable hierarchy proposals; `inf2dbt convert` creates `dbt-core v1` models + valid Airflow/Cosmos DAGs enforcing `schema_freeze: true`. |
| **Phase 3: Validation, `Recce` CI, & Hybrid LLM Loop** | `egress_guard.py`, `static_validator.py`, `dbt_validator.py`, `recce_runner.py`, `token_budget.py`, `llm_engine.py`, YAML prompts, bounded auto-fix. | Blocks non-allowlisted endpoints (`INF-SEC-001`); catches schema-freeze (`INF-VAL-002`) and lookup drift (`INF-GEN-004`); refactors `HIGH` mappings via the configured LLM gateway. |
| **Phase 4: OSS Reconciliation Engine** | `canonicalizer.py`, `query_builder.py`, `reladiff_adapter.py`, `dbt-audit-helper-ext` generator, DuckDB pushdown runner. | Executes 4-tier parity checks with zero cross-dialect false positives and supports 7-14 day billing-cycle dual-runs. |
| **Phase 5: Antigravity Skill Packaging** | Author `SKILL.md` and `references/`, run end-to-end agent transcripts on real workflow XMLs, verify TOON token efficiency. | Agent autonomously ingests XMLs, proposes a dbt hierarchy for approval, creates `dbt-core v1` models + Cosmos DAGs, validates with `Recce`, and reconciles parity. |
